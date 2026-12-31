package internal

import (
	"testing"

	"gopkg.in/yaml.v3"
)

func TestGainDefaultsToOne(t *testing.T) {
	const config = `
devices:
  - device:
      slaves:
        - modbus_registers: &registers
            - {register: 1, name: omitted}
            - {register: 2, name: empty, gain: }
            - {register: 3, name: zero, gain: 0}
            - {register: 4, name: set, gain: 0.1}
        - modbus_registers: *registers
`
	var devices Devices
	if err := yaml.Unmarshal([]byte(config), &devices); err != nil {
		t.Fatal(err)
	}
	want := []float64{1, 1, 0, 0.1}
	for i, slave := range devices.Devices[0].Device.Slaves {
		if len(slave.Registers) != len(want) {
			t.Fatalf("slave %d: got %d registers, want %d", i, len(slave.Registers), len(want))
		}
		for j, reg := range slave.Registers {
			if reg.Gain != want[j] {
				t.Errorf("slave %d, register %s: gain = %v, want %v", i, reg.Name, reg.Gain, want[j])
			}
		}
	}
}
