package internal

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

const (
	mbapHeaderSize = 7
	maxADUSize     = 260
)

// matchingTransport sends Modbus TCP requests and returns the reply that
// carries the transaction id of the request. Any other reply is discarded, as
// the Modbus Messaging on TCP/IP guide (V1.0b, 4.4.1.3) asks: gateways shared
// by several clients may deliver late replies, or the ones of another client.
type matchingTransport struct {
	address string
	timeout time.Duration
	conn    net.Conn
	// Starts at a random value: clients that count from 1 could otherwise
	// take a reply of each other for their own.
	transactionID uint16
}

func newMatchingTransport(address string, timeout time.Duration) *matchingTransport {
	var id [2]byte
	_, _ = rand.Read(id[:]) // never fails since Go 1.24
	return &matchingTransport{address: address, timeout: timeout, transactionID: binary.BigEndian.Uint16(id[:])}
}

func (t *matchingTransport) connect() error {
	if t.conn != nil {
		return nil
	}
	conn, err := net.DialTimeout("tcp", t.address, t.timeout)
	if err != nil {
		return err
	}
	t.conn = conn
	return nil
}

func (t *matchingTransport) Close() error {
	if t.conn == nil {
		return nil
	}
	err := t.conn.Close()
	t.conn = nil
	return err
}

// Send implements modbus.Transporter. The connection is opened again after an
// error that leaves it closed or in the middle of a frame.
func (t *matchingTransport) Send(request []byte) ([]byte, error) {
	if err := t.connect(); err != nil {
		return nil, err
	}
	t.transactionID++
	sent := append([]byte(nil), request...)
	binary.BigEndian.PutUint16(sent, t.transactionID)

	if err := t.conn.SetDeadline(time.Now().Add(t.timeout)); err != nil {
		_ = t.Close()
		return nil, err
	}
	if _, err := t.conn.Write(sent); err != nil {
		_ = t.Close()
		return nil, err
	}

	var discarded error
	for {
		reply, started, err := readADU(t.conn)
		if err != nil {
			if started || !IsTimeout(err) {
				_ = t.Close()
			}
			if discarded != nil && IsTimeout(err) {
				return nil, discarded
			}
			return nil, err
		}
		if id := binary.BigEndian.Uint16(reply); id != t.transactionID {
			discarded = fmt.Errorf("modbus: response transaction id '%v' does not match request '%v'", id, t.transactionID)
			continue
		}
		// The caller checks the reply against the id it wrote.
		copy(reply, request[:2])
		return reply, nil
	}
}

// readADU reads one frame. started tells whether part of it was consumed.
func readADU(r io.Reader) (adu []byte, started bool, err error) {
	header := make([]byte, mbapHeaderSize, maxADUSize)
	if n, err := io.ReadFull(r, header); err != nil {
		return nil, n > 0, err
	}
	// The length counts the unit id, already read, and the PDU.
	length := int(binary.BigEndian.Uint16(header[4:]))
	if length < 2 || length > maxADUSize-mbapHeaderSize+1 {
		return nil, true, fmt.Errorf("modbus: invalid length %d in response header", length)
	}
	adu = header[:mbapHeaderSize+length-1]
	if _, err := io.ReadFull(r, adu[mbapHeaderSize:]); err != nil {
		return nil, true, err
	}
	return adu, true, nil
}

// IsTimeout tells whether no reply arrived in time.
func IsTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
