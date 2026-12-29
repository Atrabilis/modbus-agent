package internal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"
)

type PollSession interface {
	ReadCoils(address, quantity uint16) (results []byte, err error)
	ReadDiscreteInputs(address, quantity uint16) (results []byte, err error)
	ReadHoldingRegisters(address, quantity uint16) (results []byte, err error)
	ReadInputRegisters(address, quantity uint16) (results []byte, err error)
	SetSlaveID(id byte)
	SlaveID() byte
	SetTimeout(timeout time.Duration)
	Timeout() time.Duration
	Close() error
}

// NewPollSession connects to dev. The session only reads.
func NewPollSession(dev Device) (PollSession, error) {
	c, err := NewClient(dev)
	if err != nil {
		return nil, err
	}
	return c, nil
}

// Function codes of the Modbus Application Protocol, V1.1b3.
const (
	fnReadCoils            = 0x01
	fnReadDiscreteInputs   = 0x02
	fnReadHoldingRegisters = 0x03
	fnReadInputRegisters   = 0x04
	fnWriteSingleCoil      = 0x05
	exceptionBit           = 0x80
)

// Exception codes that ask to try again: the server is busy, or a gateway got
// no reply from the device behind it.
const (
	exceptionBusy          = 0x06
	exceptionGatewayTarget = 0x0B
)

// framing puts a PDU in a frame and gets the one of its reply. A framing
// discards the replies that cannot be of the request, and keeps waiting.
type framing interface {
	// exchange sends pdu to unit and returns the PDU of the reply. want is the
	// size of a normal reply.
	exchange(conn net.Conn, timeout time.Duration, unit byte, pdu []byte, want int) ([]byte, error)
}

// Client is a Modbus client over one TCP connection, with one request at a
// time. It opens the connection again when the other side closes it.
type Client struct {
	address string
	timeout time.Duration
	unit    byte
	framing framing
	conn    net.Conn
}

// reopenDelay is the pause before opening again a connection that the other
// side closed, so that a server that refuses clients is not flooded.
const reopenDelay = 100 * time.Millisecond

// NewClient connects to dev with the framing of its mode.
func NewClient(dev Device) (*Client, error) {
	c := &Client{address: dev.Address(), timeout: dev.PollTimeout()}
	name := "Modbus TCP"
	switch dev.TransportMode() {
	case "rtu_over_tcp":
		c.framing, name = &rtuFraming{}, "Modbus RTU-over-TCP"
	default:
		c.framing = newTCPFraming()
	}
	if err := c.connect(); err != nil {
		return nil, fmt.Errorf("unable to connect to %s endpoint %s: %w", name, c.address, err)
	}
	return c, nil
}

func (c *Client) connect() error {
	if c.conn != nil {
		return nil
	}
	// Go enables TCP_NODELAY and keep-alive by default, as the Modbus TCP guide asks.
	conn, err := net.DialTimeout("tcp", c.address, c.timeout)
	if err != nil {
		return err
	}
	c.conn = conn
	return nil
}

func (c *Client) Close() error {
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn = nil
	return err
}

func (c *Client) SetSlaveID(id byte)               { c.unit = id }
func (c *Client) SlaveID() byte                    { return c.unit }
func (c *Client) SetTimeout(timeout time.Duration) { c.timeout = timeout }
func (c *Client) Timeout() time.Duration           { return c.timeout }

func (c *Client) ReadCoils(address, quantity uint16) ([]byte, error) {
	return c.read(fnReadCoils, address, quantity)
}

func (c *Client) ReadDiscreteInputs(address, quantity uint16) ([]byte, error) {
	return c.read(fnReadDiscreteInputs, address, quantity)
}

func (c *Client) ReadHoldingRegisters(address, quantity uint16) ([]byte, error) {
	return c.read(fnReadHoldingRegisters, address, quantity)
}

func (c *Client) ReadInputRegisters(address, quantity uint16) ([]byte, error) {
	return c.read(fnReadInputRegisters, address, quantity)
}

// read returns the data of the reply, whose size is always the expected one.
func (c *Client) read(function byte, address, quantity uint16) ([]byte, error) {
	reg := Register{FunctionCode: int(function), Words: int(quantity)}
	if limit := maxQuantity(reg.FunctionCode); reg.Words < 1 || reg.Words > limit {
		return nil, fmt.Errorf("modbus: quantity %d must be between 1 and %d for function %d", quantity, limit, function)
	}
	size := ExpectedResponseBytes(reg)
	pdu := request(function, address, quantity)
	reply, err := c.do(pdu, 2+size)
	if closedByPeer(err) {
		// Reading twice is harmless, so the request is sent again once.
		time.Sleep(reopenDelay)
		reply, err = c.do(pdu, 2+size)
	}
	if err != nil {
		return nil, err
	}
	if int(reply[1]) != size {
		return nil, fmt.Errorf("modbus: reply announces %d bytes, want %d", reply[1], size)
	}
	return reply[2:], nil
}

// WriteSingleCoil sets one coil; the reply must repeat the request. The request
// is sent once: a write without reply may have been executed.
func (c *Client) WriteSingleCoil(address uint16, on bool) error {
	value := uint16(0)
	if on {
		value = 0xFF00
	}
	pdu := request(fnWriteSingleCoil, address, value)
	reply, err := c.do(pdu, len(pdu))
	if err != nil {
		return err
	}
	if string(reply) != string(pdu) {
		return fmt.Errorf("modbus: reply % X does not repeat the request % X", reply, pdu)
	}
	return nil
}

func request(function byte, a, b uint16) []byte {
	pdu := binary.BigEndian.AppendUint16([]byte{function}, a)
	return binary.BigEndian.AppendUint16(pdu, b)
}

// do sends a request once. After an error that closed the connection or left
// it in the middle of a frame, the next request opens another one.
func (c *Client) do(pdu []byte, want int) ([]byte, error) {
	if err := c.connect(); err != nil {
		return nil, err
	}
	reply, err := c.framing.exchange(c.conn, c.timeout, c.unit, pdu, want)
	if err != nil {
		var kept *keptError
		if errors.As(err, &kept) {
			return nil, kept.error
		}
		_ = c.Close()
		return nil, err
	}
	if reply[0] == pdu[0]|exceptionBit {
		return nil, &ExceptionError{Function: reply[0], Code: reply[1]}
	}
	return reply, nil
}

// keptError is an error that leaves the connection usable.
type keptError struct{ error }

func (e *keptError) Unwrap() error { return e.error }

// ExceptionError is a reply that rejects the request.
type ExceptionError struct{ Function, Code byte }

var exceptionNames = map[byte]string{
	0x01: "illegal function",
	0x02: "illegal data address",
	0x03: "illegal data value",
	0x04: "server device failure",
	0x05: "acknowledge",
	0x06: "server device busy",
	0x08: "memory parity error",
	0x0A: "gateway path unavailable",
	0x0B: "gateway target device failed to respond",
}

func (e *ExceptionError) Error() string {
	name := exceptionNames[e.Code]
	if name == "" {
		name = "unknown"
	}
	return fmt.Sprintf("modbus: exception '%d' (%s), function '%d'", e.Code, name, e.Function&^exceptionBit)
}

// foreignReplyError is the error of a request whose time ran out while only
// replies to other requests arrived.
type foreignReplyError struct{ text string }

func (e *foreignReplyError) Error() string { return e.text }

// frameError is a frame that arrived damaged.
type frameError struct{ text string }

func (e *frameError) Error() string { return e.text }

// IsTimeout tells whether no reply arrived in time.
func IsTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// IsNoReply tells whether the device did not answer a request, as opposed to
// answering with an error.
func IsNoReply(err error) bool {
	var foreign *foreignReplyError
	return IsTimeout(err) || closedByPeer(err) || errors.As(err, &foreign)
}

// closedByPeer tells whether the other side closed the connection.
func closedByPeer(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)
}
