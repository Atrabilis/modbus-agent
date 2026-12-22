package internal

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
)

func testSlave() Slave {
	return Slave{
		Name: "inv1", SlaveID: 1, Offset: 1,
		Registers: []Register{
			{Register: 5001, FunctionCode: 4, Name: "power", Words: 1, Datatype: "U16", Gain: 0.1, Description: "AC power"},
			{Register: 5003, FunctionCode: 4, Name: "energy", Words: 2, Datatype: "U32", Gain: 1, Unit: "kWh"},
		},
	}
}

func TestSlaveMapIsStableAndReproducible(t *testing.T) {
	h1, c1 := SlaveMap(testSlave())
	h2, c2 := SlaveMap(testSlave())
	if h1 != h2 || string(c1) != string(c2) {
		t.Fatal("same map must give the same hash and content")
	}
	if !strings.HasPrefix(h1, MapHashPrefix) || len(h1) != len(MapHashPrefix)+32 {
		t.Fatalf("unexpected hash format %q", h1)
	}
	sum := sha256.Sum256(c1)
	if h1 != MapHashPrefix+hex.EncodeToString(sum[:16]) {
		t.Fatal("the hash must be recomputable from the stored content")
	}
}

func TestSlaveMapIgnoresIdentityAndDocs(t *testing.T) {
	base, _ := SlaveMap(testSlave())
	other := testSlave()
	other.Name, other.SlaveID = "inv7", 7
	other.Registers[0].Description = "changed"
	if h, _ := SlaveMap(other); h != base {
		t.Error("slave name, id and descriptions must not change the hash")
	}
}

func TestSlaveMapChangesWithDecoding(t *testing.T) {
	base, _ := SlaveMap(testSlave())
	changes := map[string]func(*Slave){
		"gain":     func(s *Slave) { s.Registers[0].Gain = 0.01 },
		"datatype": func(s *Slave) { s.Registers[0].Datatype = "S16" },
		"address":  func(s *Slave) { s.Registers[1].Register = 5004 },
		"offset":   func(s *Slave) { s.Offset = 0 },
		"decimals": func(s *Slave) { d := 2; s.Registers[0].Decimals = &d },
		"removed":  func(s *Slave) { s.Registers = s.Registers[:1] },
	}
	for name, change := range changes {
		s := testSlave()
		change(&s)
		if h, _ := SlaveMap(s); h == base {
			t.Errorf("changing %s must change the hash", name)
		}
	}
}
