package internal

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

// rtuFraming is Modbus RTU frames over a TCP connection, as serial gateways
// send them (Modbus over Serial Line V1.02, 2.4.1). Frames carry no
// transaction id, so a late reply can only be told apart by its unit, function
// and size. Whatever is waiting to be read is dropped before each request.
type rtuFraming struct {
	// late is set when the last reply did not arrive or arrived damaged: more
	// of it may still be on its way.
	late bool
}

const (
	rtuPendingWait = time.Millisecond
	// rtuSilence is how long the line must be quiet after a lost reply.
	rtuSilence = 50 * time.Millisecond
)

func (f *rtuFraming) exchange(conn net.Conn, timeout time.Duration, unit byte, pdu []byte, want int) ([]byte, error) {
	if err := f.drain(conn); err != nil {
		return nil, err
	}
	adu := append([]byte{unit}, pdu...)
	adu = binary.LittleEndian.AppendUint16(adu, crc16(adu))
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	if _, err := conn.Write(adu); err != nil {
		return nil, err
	}

	var foreign error
	for {
		reply, err := readRTUFrame(conn)
		if err != nil {
			f.late = true
			if _, damaged := err.(*frameError); !damaged && !IsTimeout(err) {
				return nil, err
			}
			if foreign != nil {
				err = foreign
			}
			return nil, &keptError{err}
		}
		body := reply[1:]
		if reply[0] == unit && (body[0] == pdu[0]|exceptionBit || body[0] == pdu[0] && len(body) == want) {
			return body, nil
		}
		foreign = &foreignReplyError{fmt.Sprintf(
			"modbus: discarded a reply of unit %d, function %d and %d bytes; want unit %d, function %d and %d bytes",
			reply[0], body[0], len(body), unit, pdu[0], want)}
	}
}

// drain drops what arrived after the last reply.
func (f *rtuFraming) drain(conn net.Conn) error {
	quiet := rtuPendingWait
	if f.late {
		quiet = rtuSilence
	}
	limit := time.Now().Add(10 * quiet)
	buf := make([]byte, 256)
	for time.Now().Before(limit) {
		if err := conn.SetReadDeadline(time.Now().Add(quiet)); err != nil {
			return err
		}
		if _, err := conn.Read(buf); err != nil {
			if IsTimeout(err) {
				break
			}
			return err
		}
	}
	f.late = false
	return nil
}

// readRTUFrame reads one reply, without its checksum. RTU frames carry no
// length, so it comes from the function code.
func readRTUFrame(r io.Reader) ([]byte, error) {
	frame := make([]byte, 3, 3+255+2)
	if _, err := io.ReadFull(r, frame); err != nil {
		return nil, err
	}
	var size int
	switch function := frame[1]; {
	case function&exceptionBit != 0:
		size = 3
	case function >= fnReadCoils && function <= fnReadInputRegisters:
		size = 3 + int(frame[2])
	case function == fnWriteSingleCoil:
		size = 6
	default:
		return nil, &frameError{fmt.Sprintf("modbus: unexpected function %d in a reply", function)}
	}
	frame = frame[:size+2]
	if _, err := io.ReadFull(r, frame[3:]); err != nil {
		return nil, err
	}
	if seen, got := binary.LittleEndian.Uint16(frame[size:]), crc16(frame[:size]); seen != got {
		return nil, &frameError{fmt.Sprintf("modbus: crc mismatch exp=0x%04X got=0x%04X", got, seen)}
	}
	return frame[:size], nil
}

func crc16(b []byte) uint16 {
	var crc uint16 = 0xFFFF
	for _, v := range b {
		crc ^= uint16(v)
		for i := 0; i < 8; i++ {
			if crc&1 != 0 {
				crc = (crc >> 1) ^ 0xA001
			} else {
				crc >>= 1
			}
		}
	}
	return crc
}
