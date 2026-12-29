package internal

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// serve accepts connections and hands every request of size bytes to handle,
// with its number counting from 0. handle returns false to close the
// connection.
func serve(t *testing.T, size int, handle func(conn net.Conn, n int, req []byte) bool) (port int, conns *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	conns = &atomic.Int32{}
	var requests atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conns.Add(1)
			go func() {
				defer func() { _ = conn.Close() }()
				for {
					req := make([]byte, size)
					if _, err := io.ReadFull(conn, req); err != nil {
						return
					}
					if !handle(conn, int(requests.Add(1))-1, req) {
						return
					}
				}
			}()
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port, conns
}

func rtuReply(b ...byte) []byte { return binary.LittleEndian.AppendUint16(b, crc16(b)) }

func client(t *testing.T, mode string, port int) *Client {
	t.Helper()
	c, err := NewClient(Device{IP: "127.0.0.1", Port: port, Mode: mode, TimeoutMs: 150})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	c.SetSlaveID(7)
	return c
}

func wantWord(t *testing.T, c *Client, addr uint16, want uint16) {
	t.Helper()
	got, err := c.ReadHoldingRegisters(addr, 1)
	if err != nil {
		t.Fatalf("register %d: %v", addr, err)
	}
	if v := binary.BigEndian.Uint16(got); v != want {
		t.Fatalf("register %d = %d, want %d", addr, v, want)
	}
}

func TestClientReopensAClosedConnection(t *testing.T) {
	t.Parallel()
	for mode, size := range map[string]int{"tcp": 12, "rtu_over_tcp": 8} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			port, conns := serve(t, size, func(conn net.Conn, n int, req []byte) bool {
				if n == 1 {
					return false
				}
				if mode == "tcp" {
					_, _ = conn.Write([]byte{req[0], req[1], 0, 0, 0, 5, 7, 3, 2, 0, req[9]})
				} else {
					_, _ = conn.Write(rtuReply(7, 3, 2, 0, req[3]))
				}
				return true
			})
			c := client(t, mode, port)
			for addr := uint16(1); addr <= 3; addr++ {
				wantWord(t, c, addr, addr)
			}
			if n := conns.Load(); n != 2 {
				t.Fatalf("%d connections, want 2", n)
			}
		})
	}
}

func TestClientGivesUpWhenEveryConnectionIsClosed(t *testing.T) {
	t.Parallel()
	port, conns := serve(t, 12, func(net.Conn, int, []byte) bool { return false })
	_, err := client(t, "tcp", port).ReadHoldingRegisters(1, 1)
	if !closedByPeer(err) || !IsNoReply(err) || conns.Load() != 2 {
		t.Fatalf("err=%v after %d connections, want a closed connection after 2", err, conns.Load())
	}
}

func TestTCPRepliesThatDoNotFitTheRequest(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		body []byte // from the protocol id on
		want string
	}{
		"unit":        {[]byte{0, 0, 0, 5, 9, 3, 2, 0, 1}, "unit id"},
		"function":    {[]byte{0, 0, 0, 5, 7, 4, 2, 0, 1}, "function"},
		"size":        {[]byte{0, 0, 0, 7, 7, 3, 4, 0, 1, 0, 2}, "response of 6 bytes, want 4"},
		"byte count":  {[]byte{0, 0, 0, 5, 7, 3, 9, 0, 1}, "announces 9 bytes"},
		"protocol id": {[]byte{0, 1, 0, 5, 7, 3, 2, 0, 1}, "protocol id"},
		"length":      {[]byte{0x25, 0, 0, 1, 7, 3, 2, 0, 1}, "protocol id"},
		"exception":   {[]byte{0, 0, 0, 3, 7, 0x83, 2}, "exception '2' (illegal data address), function '3'"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			port, _ := serve(t, 12, func(conn net.Conn, _ int, req []byte) bool {
				_, _ = conn.Write(append(req[:2:2], tc.body...))
				return true
			})
			_, err := client(t, "tcp", port).ReadHoldingRegisters(1, 1)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

// The reply to a request that was given up must not be taken for the next one.
func TestRTUDropsALateReply(t *testing.T) {
	t.Parallel()
	port, _ := serve(t, 8, func(conn net.Conn, n int, req []byte) bool {
		if n == 0 {
			time.Sleep(170 * time.Millisecond) // the client waits 150 ms
		}
		_, _ = conn.Write(rtuReply(7, 3, 2, 0, req[3]))
		return true
	})
	c := client(t, "rtu_over_tcp", port)
	if _, err := c.ReadHoldingRegisters(1, 1); !IsTimeout(err) {
		t.Fatalf("first read: %v, want a timeout", err)
	}
	wantWord(t, c, 2, 2)
	wantWord(t, c, 3, 3)
}

func TestRTUWaitsForItsOwnReply(t *testing.T) {
	t.Parallel()
	port, _ := serve(t, 8, func(conn net.Conn, _ int, req []byte) bool {
		_, _ = conn.Write(rtuReply(9, 3, 2, 0, 99))       // another unit
		_, _ = conn.Write(rtuReply(7, 4, 2, 0, 99))       // another function
		_, _ = conn.Write(rtuReply(7, 3, 4, 0, 99, 0, 1)) // another size
		if req[3] != 50 {
			_, _ = conn.Write(rtuReply(7, 3, 2, 0, req[3]))
		}
		return true
	})
	c := client(t, "rtu_over_tcp", port)
	wantWord(t, c, 5, 5)
	var foreign *foreignReplyError
	if _, err := c.ReadHoldingRegisters(50, 1); !errors.As(err, &foreign) {
		t.Fatalf("err = %v, want only foreign replies", err)
	}
	wantWord(t, c, 6, 6)
}

func TestRTUExceptionAndDamagedFrame(t *testing.T) {
	t.Parallel()
	port, conns := serve(t, 8, func(conn net.Conn, n int, req []byte) bool {
		switch n {
		case 0:
			_, _ = conn.Write(rtuReply(7, 0x83, 6))
		case 1:
			_, _ = conn.Write([]byte{7, 3, 2, 0, 1, 0xAA, 0xBB})
		default:
			_, _ = conn.Write(rtuReply(7, 3, 2, 0, req[3]))
		}
		return true
	})
	c := client(t, "rtu_over_tcp", port)
	var exception *ExceptionError
	if _, err := c.ReadHoldingRegisters(1, 1); !errors.As(err, &exception) || exception.Code != exceptionBusy {
		t.Fatalf("err = %v, want exception 6", err)
	}
	var damaged *frameError
	if _, err := c.ReadHoldingRegisters(1, 1); !errors.As(err, &damaged) {
		t.Fatalf("err = %v, want a damaged frame", err)
	}
	wantWord(t, c, 4, 4)
	if n := conns.Load(); n != 1 {
		t.Fatalf("%d connections, want 1", n)
	}
}

// The longest replies must fit in the buffers of both framings.
func TestLongestReplies(t *testing.T) {
	t.Parallel()
	for mode, size := range map[string]int{"tcp": 12, "rtu_over_tcp": 8} {
		port, _ := serve(t, size, func(conn net.Conn, _ int, req []byte) bool {
			body := append([]byte{7, 3, 250}, make([]byte, 250)...)
			if mode == "tcp" {
				_, _ = conn.Write(append([]byte{req[0], req[1], 0, 0, 0, 253}, body...))
			} else {
				_, _ = conn.Write(rtuReply(body...))
			}
			return true
		})
		c := client(t, mode, port)
		if b, err := c.ReadHoldingRegisters(1, 125); err != nil || len(b) != 250 {
			t.Errorf("%s: %d bytes, %v", mode, len(b), err)
		}
		if _, err := c.ReadHoldingRegisters(1, 126); err == nil {
			t.Errorf("%s: 126 registers were accepted", mode)
		}
	}
	if _, err := readRTUFrame(strings.NewReader(string(append([]byte{7, 3, 255}, make([]byte, 257)...)))); err == nil {
		t.Error("a frame with a wrong checksum was accepted")
	}
}

func TestWriteSingleCoil(t *testing.T) {
	t.Parallel()
	port, _ := serve(t, 12, func(conn net.Conn, n int, req []byte) bool {
		switch n {
		case 0:
			_, _ = conn.Write(req)
		case 1:
			req[10] = 0
			_, _ = conn.Write(req)
		case 2:
			return false
		default:
			t.Error("a write was sent again")
		}
		return true
	})
	c := client(t, "tcp", port)
	if err := c.WriteSingleCoil(3, true); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteSingleCoil(3, true); err == nil {
		t.Error("a reply that does not repeat the request was accepted")
	}
	if err := c.WriteSingleCoil(3, true); err == nil {
		t.Error("a closed connection was taken for a success")
	}
}

func TestReadRetryCount(t *testing.T) {
	n := func(v int) *int { return &v }
	timeout := &net.OpError{Op: "read", Err: timeoutError{}}
	foreign := &foreignReplyError{}
	for name, tc := range map[string]struct {
		dev  Device
		err  error
		want int
	}{
		"timeout, default":            {Device{}, timeout, 1},
		"timeout, configured":         {Device{TimeoutRetries: n(4)}, timeout, 4},
		"timeout, disabled":           {Device{TimeoutRetries: n(0)}, timeout, 0},
		"foreign, default":            {Device{}, foreign, 1},
		"foreign, own setting":        {Device{TransactionIDRetries: n(0)}, foreign, 0},
		"foreign, highest of the two": {Device{TransactionIDRetries: n(2), TimeoutRetries: n(5)}, foreign, 5},
		"damaged frame":               {Device{}, &frameError{}, 1},
		"busy":                        {Device{}, &ExceptionError{Code: 6}, 1},
		"no reply behind the gateway": {Device{}, &ExceptionError{Code: 11}, 1},
		"illegal address":             {Device{TimeoutRetries: n(5)}, &ExceptionError{Code: 2}, 0},
		"connection closed":           {Device{TimeoutRetries: n(5)}, io.EOF, 5},
		"connection refused":          {Device{TimeoutRetries: n(5)}, &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, 0},
	} {
		if got := tc.dev.ReadRetryCount(tc.err); got != tc.want {
			t.Errorf("%s: %d retries, want %d", name, got, tc.want)
		}
	}
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestDeviceAddress(t *testing.T) {
	for want, dev := range map[string]Device{
		"192.0.2.1:502": {IP: "192.0.2.1"}, "192.0.2.1:1502": {IP: "192.0.2.1", Port: 1502}, "[2001:db8::1]:502": {IP: "2001:db8::1"},
	} {
		if got := dev.Address(); got != want {
			t.Errorf("Address() = %s, want %s", got, want)
		}
	}
}

func TestValidateRequestRanges(t *testing.T) {
	reg := Register{Register: 100, FunctionCode: 3, Words: 1, Datatype: "U16"}
	for name, tc := range map[string]struct {
		slave Slave
		edit  func(*Register)
		ok    bool
	}{
		"good":            {Slave{SlaveID: 255}, func(*Register) {}, true},
		"slave id":        {Slave{SlaveID: 256}, func(*Register) {}, false},
		"negative":        {Slave{Offset: 101}, func(*Register) {}, false},
		"last address":    {Slave{Offset: -65435}, func(*Register) {}, true},
		"past the end":    {Slave{Offset: -65436}, func(*Register) {}, false},
		"125 registers":   {Slave{}, func(r *Register) { r.Words, r.Datatype = 125, "HEX" }, true},
		"126 registers":   {Slave{}, func(r *Register) { r.Words, r.Datatype = 126, "HEX" }, false},
		"2001 coils":      {Slave{}, func(r *Register) { r.Words, r.FunctionCode = 2001, 1 }, false},
		"default as fc 3": {Slave{}, func(r *Register) { r.Words, r.FunctionCode = 126, 0 }, false},
	} {
		r := reg
		tc.edit(&r)
		if got := validateRequest(tc.slave, r); (got == "") != tc.ok {
			t.Errorf("%s: %q", name, got)
		}
	}
}
