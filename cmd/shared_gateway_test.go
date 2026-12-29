package main

import (
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/atrabilis/modbus-agent/internal"
)

// sharedGateway behaves like a controller polled by several clients: it leaves
// requests without reply and delivers replies of other clients.
type sharedGateway struct {
	answer  func(n int) bool    // whether request n, from 0, gets its reply
	foreign int                 // replies of another client sent before each own one, or instead of it
	cutAt   int                 // request answered with half a frame; -1 for none
	drop    func(conn int) bool // whether connection conn, from 1, is closed at its first request
	conns   atomic.Int32
	// delayFirst is how late the first reply is.
	delayFirst time.Duration
	seen       atomic.Int32
}

func (g *sharedGateway) start(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go g.serve(conn, g.conns.Add(1))
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

func (g *sharedGateway) serve(conn net.Conn, number int32) {
	defer func() { _ = conn.Close() }()
	reply := func(id uint16, req []byte, value uint16) []byte {
		quantity := binary.BigEndian.Uint16(req[10:12])
		b := binary.BigEndian.AppendUint16(nil, id)
		b = append(b, 0, 0)
		b = binary.BigEndian.AppendUint16(b, 3+2*quantity)
		b = append(b, req[6], req[7], byte(2*quantity))
		for range quantity {
			b = binary.BigEndian.AppendUint16(b, value)
		}
		return b
	}
	for {
		req := make([]byte, 12)
		if _, err := io.ReadFull(conn, req); err != nil {
			return
		}
		if g.drop != nil && g.drop(int(number)) {
			return
		}
		n := int(g.seen.Add(1)) - 1
		id := binary.BigEndian.Uint16(req)
		for i := range g.foreign {
			_, _ = conn.Write(reply(id+1000+uint16(i), req, 9999))
		}
		own := reply(id, req, binary.BigEndian.Uint16(req[8:10]))
		switch {
		case n == g.cutAt:
			_, _ = conn.Write(own[:8])
		case g.answer == nil || g.answer(n):
			if n == 0 {
				time.Sleep(g.delayFirst)
			}
			_, _ = conn.Write(own)
		}
	}
}

// The value of every register is its own address, so a reply taken from
// another request would show.
func sharedDevice(port, timeoutRetries int) internal.Device {
	dev := internal.Device{
		Name: "ncu", IP: "127.0.0.1", Port: port, TimeoutMs: 60, TimeoutRetries: &timeoutRetries,
		Slaves: []internal.Slave{{Name: "ncu", SlaveID: 1}},
	}
	for _, addr := range []int{10, 20, 30, 40} {
		dev.Slaves[0].Registers = append(dev.Slaves[0].Registers,
			internal.Register{Register: addr, FunctionCode: 3, Name: "r" + string(rune('0'+addr/10)), Words: 1, Datatype: "U16", Gain: 1})
	}
	return dev
}

func checkShared(t *testing.T, dev internal.Device, want int) (requests int, out string) {
	t.Helper()
	samples, out, requests, _, err := pollDevice("plant_x", dev, time.Now().UTC())
	if err != nil {
		t.Fatalf("pollDevice: %v", err)
	}
	if len(samples) != want {
		t.Fatalf("got %d samples, want %d\n%s", len(samples), want, out)
	}
	for _, s := range samples {
		if got, exp := s.Fields[s.Field], float64(s.Field[1]-'0')*10; got != exp {
			t.Errorf("%s = %v, want %v", s.Field, got, exp)
		}
	}
	return requests, out
}

func TestPollDeviceDiscardsRepliesOfOtherClients(t *testing.T) {
	t.Parallel()
	g := &sharedGateway{foreign: 5, cutAt: -1}
	if requests, out := checkShared(t, sharedDevice(g.start(t), 0), 4); requests != 4 {
		t.Fatalf("%d requests, want 4: a foreign reply must not cost a new request\n%s", requests, out)
	}
}

func TestPollDeviceRetriesUnansweredReads(t *testing.T) {
	t.Parallel()
	third := func(n int) bool { return n%3 == 2 }

	g := &sharedGateway{answer: third, foreign: 1, cutAt: -1}
	requests, out := checkShared(t, sharedDevice(g.start(t), 5), 4)
	if requests != 12 || g.conns.Load() != 1 {
		t.Errorf("%d requests in %d connections, want 12 in 1\n%s", requests, g.conns.Load(), out)
	}
	if !strings.Contains(out, "answered after 2 retries") {
		t.Errorf("the retries are not reported:\n%s", out)
	}

	g = &sharedGateway{answer: third, cutAt: -1}
	if requests, out = checkShared(t, sharedDevice(g.start(t), 0), 1); requests != 4 {
		t.Errorf("without timeout_retries there were %d requests, want 4\n%s", requests, out)
	}
	if !strings.Contains(out, "i/o timeout") {
		t.Errorf("the timeout is not reported:\n%s", out)
	}
}

func TestPollDeviceReconnectsAfterHalfAFrame(t *testing.T) {
	t.Parallel()
	g := &sharedGateway{cutAt: 1}
	if _, out := checkShared(t, sharedDevice(g.start(t), 2), 4); g.conns.Load() != 2 {
		t.Fatalf("%d connections, want 2\n%s", g.conns.Load(), out)
	}
}

// Some gateways close most connections at the first request and serve the rest
// normally. The healthcheck must not take that for a slave that is off.
func TestPollDeviceInsistsWhenConnectionsAreClosed(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		retries, good, samples int
		check                  bool
	}{
		"reads":                {5, 9, 4, false},
		"healthcheck":          {5, 9, 4, true},
		"too few retries":      {1, 9, 2, false}, // the first two blocks are lost
		"healthcheck gives up": {1, 9, 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := &sharedGateway{cutAt: -1, drop: func(conn int) bool { return conn < tc.good }}
			dev := sharedDevice(g.start(t), tc.retries)
			if tc.check {
				dev.Healthcheck = &internal.HealthcheckConfig{Probes: []internal.HealthcheckProbe{{FunctionCode: 3, Register: 10, Words: 1}}}
			}
			checkShared(t, dev, tc.samples)
		})
	}
}

func TestPollDeviceRetriesOnceByDefault(t *testing.T) {
	t.Parallel()
	g := &sharedGateway{answer: func(n int) bool { return n%2 == 1 }, cutAt: -1}
	dev := sharedDevice(g.start(t), 0)
	dev.TimeoutRetries = nil
	if requests, out := checkShared(t, dev, 4); requests != 8 {
		t.Fatalf("%d requests, want 8\n%s", requests, out)
	}
}

// A device that is off must not make the run much longer because of the retries.
func TestPollDeviceStopsRetryingASilentDevice(t *testing.T) {
	t.Parallel()
	g := &sharedGateway{answer: func(int) bool { return false }, cutAt: -1}
	if requests, out := checkShared(t, sharedDevice(g.start(t), 2), 0); requests != 3*3+1 {
		t.Fatalf("%d requests, want 10: three blocks with two retries and one without\n%s", requests, out)
	}
}

// A late reply used to shift every later read of the run by one.
func TestPollDeviceLateReplyDoesNotShiftTheNextOnes(t *testing.T) {
	t.Parallel()
	g := &sharedGateway{cutAt: -1, delayFirst: 90 * time.Millisecond}
	if requests, out := checkShared(t, sharedDevice(g.start(t), 1), 4); requests != 5 {
		t.Fatalf("%d requests, want 5\n%s", requests, out)
	}
}
