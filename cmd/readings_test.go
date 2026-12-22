package main

import (
	"testing"
	"time"

	"github.com/atrabilis/modbus-agent/internal"
)

func TestBuildReadingsGroupsBySeriesAndKeepsTheirBlocks(t *testing.T) {
	ts := time.Unix(1_800_000_000, 0).UTC()
	b1 := &internal.RawBlock{FunctionCode: 3, StartAddress: 100, Quantity: 1, Data: []byte{0, 3}}
	b2 := &internal.RawBlock{FunctionCode: 3, StartAddress: 200, Quantity: 1, Data: []byte{0, 4}}
	tags := func(module string) map[string]string {
		t := map[string]string{"plant": "p", "device_name": "meter", "slave_name": "s1", "slave_id": "1", "module_number": module, "unit": "V"}
		return t
	}
	samples := []sample{
		{Tags: tags("5"), Timestamp: ts, Field: "Voltage A", Rounded: 0.3, Block: b1, SlaveID: 1, MapHash: "m1:x", Protocol: "modbus_tcp"},
		{Tags: tags("5"), Timestamp: ts, Field: "raw_ignored", Rounded: "00", Block: b1, SlaveID: 1, MapHash: "m1:x", Protocol: "modbus_tcp"},
		{Tags: tags("6"), Timestamp: ts, Field: "freq", Rounded: 50.0, Block: b2, SlaveID: 1, MapHash: "m1:x", Protocol: "modbus_tcp"},
		{Tags: map[string]string{"device_name": "meter"}, Timestamp: ts, Field: "orphan", Rounded: 1.0},
	}
	got := buildReadings(samples, "ion_7650", "v1.1.0-0-gabc1234")
	if len(got) != 2 {
		t.Fatalf("expected one reading per series (2), got %d: %+v", len(got), got)
	}
	r := got[0]
	if r.Source != "ion_7650" || r.Plant != "p" || r.Device != "meter" || r.Subdevice != "s1" || !r.Timestamp.Equal(ts) {
		t.Fatalf("identity: %+v", r)
	}
	if r.Fields["voltage_a"] != 0.3 || len(r.Fields) != 1 {
		t.Fatalf("fields must use the shadow names and skip raw_*: %+v", r.Fields)
	}
	if r.Tags["module_number"] != "5" || r.Tags["plant"] != "p" {
		t.Fatalf("tags: %+v", r.Tags)
	}
	if _, ok := r.Tags["unit"]; ok {
		t.Fatal("unit is not a series tag")
	}
	if r.RecordKey == got[1].RecordKey || r.RecordKey == "" {
		t.Fatal("each series needs its own record_key")
	}
	if r.Meta["slave_id"] != 1 || r.Protocol != "modbus_tcp" || r.MapHash != "m1:x" || r.CollectorVersion != "v1.1.0-0-gabc1234" {
		t.Fatalf("metadata: %+v", r)
	}
	blocks, err := internal.DecodeRawBlocks(r.Raw)
	if err != nil || len(blocks) != 1 || blocks[0].StartAddress != 100 {
		t.Fatalf("raw must hold only the block that fed this series: %+v %v", blocks, err)
	}
}

func TestRegisterMapsAreDistinct(t *testing.T) {
	slave := internal.Slave{Name: "a", SlaveID: 1, Registers: []internal.Register{{Register: 1, FunctionCode: 3, Name: "x", Words: 1, Datatype: "U16", Gain: 1}}}
	other := slave
	other.Name, other.SlaveID = "b", 2
	devices := internal.Devices{Source: "src", Devices: []internal.DeviceItem{{Device: internal.Device{Slaves: []internal.Slave{slave, other}}}}}
	maps := registerMaps(devices)
	if len(maps) != 1 || maps[0].Source != "src" {
		t.Fatalf("two slaves with the same map must give one entry: %+v", maps)
	}
}
