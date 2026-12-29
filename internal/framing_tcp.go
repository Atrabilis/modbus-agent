package internal

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

const (
	mbapHeaderSize = 7
	maxADUSize     = 260
)

// tcpFraming is Modbus TCP: Modbus Messaging on TCP/IP Implementation Guide
// V1.0b. A reply belongs to the request with its transaction id (4.4.1.3):
// servers shared by several clients may deliver late replies, or the ones of
// another client.
type tcpFraming struct {
	// Starts at a random value: clients that count from 1 could otherwise
	// take a reply of each other for their own.
	transactionID uint16
}

func newTCPFraming() *tcpFraming {
	var id [2]byte
	_, _ = rand.Read(id[:]) // never fails since Go 1.24
	return &tcpFraming{transactionID: binary.BigEndian.Uint16(id[:])}
}

func (f *tcpFraming) exchange(conn net.Conn, timeout time.Duration, unit byte, pdu []byte, want int) ([]byte, error) {
	f.transactionID++
	adu := binary.BigEndian.AppendUint16(make([]byte, 0, mbapHeaderSize+len(pdu)), f.transactionID)
	adu = append(adu, 0, 0) // protocol id
	adu = binary.BigEndian.AppendUint16(adu, uint16(1+len(pdu)))
	adu = append(append(adu, unit), pdu...)
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	if _, err := conn.Write(adu); err != nil {
		return nil, err
	}

	var foreign error
	for {
		reply, started, err := readTCPFrame(conn)
		if err != nil {
			if !IsTimeout(err) {
				return nil, err
			}
			if foreign != nil {
				err = foreign
			}
			if started { // the rest of the frame would be read as the next one
				return nil, err
			}
			return nil, &keptError{err}
		}
		if id := binary.BigEndian.Uint16(reply); id != f.transactionID {
			foreign = &foreignReplyError{fmt.Sprintf("modbus: response transaction id '%v' does not match request '%v'", id, f.transactionID)}
			continue
		}
		body := reply[mbapHeaderSize:]
		switch {
		case reply[6] != unit:
			return nil, &keptError{fmt.Errorf("modbus: response unit id '%v' does not match request '%v'", reply[6], unit)}
		case body[0] == pdu[0]|exceptionBit && len(body) == 2:
			return body, nil
		case body[0] != pdu[0]:
			return nil, &keptError{fmt.Errorf("modbus: response function '%v' does not match request '%v'", body[0], pdu[0])}
		case len(body) != want:
			return nil, &keptError{fmt.Errorf("modbus: response of %d bytes, want %d", len(body), want)}
		}
		return body, nil
	}
}

// readTCPFrame reads one frame. started tells whether part of it was consumed.
func readTCPFrame(r io.Reader) (adu []byte, started bool, err error) {
	header := make([]byte, mbapHeaderSize, maxADUSize)
	if n, err := io.ReadFull(r, header); err != nil {
		return nil, n > 0, err
	}
	if id := binary.BigEndian.Uint16(header[2:]); id != 0 {
		return nil, true, &frameError{fmt.Sprintf("modbus: invalid protocol id %d in response header", id)}
	}
	// The length counts the unit id, already read, and the PDU.
	length := int(binary.BigEndian.Uint16(header[4:]))
	if length < 3 || length > maxADUSize-mbapHeaderSize+1 {
		return nil, true, &frameError{fmt.Sprintf("modbus: invalid length %d in response header", length)}
	}
	adu = header[:mbapHeaderSize+length-1]
	if _, err := io.ReadFull(r, adu[mbapHeaderSize:]); err != nil {
		return nil, true, err
	}
	return adu, true, nil
}
