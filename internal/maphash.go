package internal

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// MapHashPrefix versions the way MapHash is computed. Change it if the
// hashed content ever changes, so old and new hashes cannot be confused.
const MapHashPrefix = "m1:"

// mapDefinition is what MapHash covers for one slave: everything that decides
// how the bytes read from the device become named values. Connection
// settings, the slave name and id, descriptions and storage outputs are left
// out, so moving a device or adding an output does not change the hash, and
// two slaves read with the same map share it.
type mapDefinition struct {
	Offset    int           `json:"offset"`
	Registers []mapRegister `json:"registers"`
}

type mapRegister struct {
	Register     int               `json:"register"`
	FunctionCode int               `json:"function_code"`
	Name         string            `json:"name"`
	Words        int               `json:"words"`
	Datatype     string            `json:"datatype"`
	Unit         string            `json:"unit,omitempty"`
	Gain         float64           `json:"gain"`
	Decimals     *int              `json:"decimals,omitempty"`
	ModuleNumber int               `json:"module_number,omitempty"`
	ModuleLabel  string            `json:"module_label,omitempty"`
	Tags         map[string]string `json:"tags,omitempty"`
}

// SlaveMap returns the hash of the register map of slave and the canonical
// JSON it was computed from. The JSON is what the readings output stores in
// its maps table, so any stored hash can be recomputed from its content.
func SlaveMap(slave Slave) (hash string, content []byte) {
	def := mapDefinition{Offset: slave.Offset, Registers: make([]mapRegister, 0, len(slave.Registers))}
	for _, r := range slave.Registers {
		def.Registers = append(def.Registers, mapRegister{
			Register:     r.Register,
			FunctionCode: r.FunctionCode,
			Name:         r.Name,
			Words:        r.Words,
			Datatype:     r.Datatype,
			Unit:         r.Unit,
			Gain:         r.Gain,
			Decimals:     r.Decimals,
			ModuleNumber: r.Flags.ModuleNumber,
			ModuleLabel:  r.Flags.ModuleLabel,
			Tags:         r.Tags,
		})
	}
	// Struct fields marshal in declaration order and map keys sorted, so the
	// output is stable for the same map.
	content, err := json.Marshal(def)
	if err != nil {
		// Only plain strings and numbers are marshalled; this cannot fail.
		panic(err)
	}
	sum := sha256.Sum256(content)
	return MapHashPrefix + hex.EncodeToString(sum[:16]), content
}
