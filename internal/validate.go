package internal

import (
	"fmt"
	"sort"
	"strings"
)

// minWordsByDatatype lists every datatype decodeRegisterValue understands and
// the number of 16-bit words it needs when read as holding/input registers
// (function codes 0, 3 and 4). Text and raw types need at least one word.
var minWordsByDatatype = map[string]int{
	"U8":    1,
	"U16":   1,
	"S16":   1,
	"U32":   2,
	"S32":   2,
	"U32LE": 2,
	"S32LE": 2,
	"F32BE": 2,
	"U64BE": 4,
	"S64BE": 4,
	"STR":   1,
	"UTF8":  1,
	"HEX":   1,
}

// maxCoilsByDatatype lists the datatypes decodeCoilsResponse can pack coils or
// discrete inputs into (function codes 1 and 2), with the maximum number of
// bits each one holds. Zero means no fixed limit (raw and text types).
var maxCoilsByDatatype = map[string]int{
	"U8":    8,
	"U16":   16,
	"S16":   16,
	"U32":   32,
	"S32":   32,
	"U32LE": 32,
	"S32LE": 32,
	"HEX":   0,
	"STR":   0,
	"UTF8":  0,
}

// SupportedDatatypes returns the datatypes accepted for holding/input
// registers, sorted. Tests use it to keep validation and decoding in sync.
func SupportedDatatypes() []string {
	out := make([]string, 0, len(minWordsByDatatype))
	for dt := range minWordsByDatatype {
		out = append(out, dt)
	}
	sort.Strings(out)
	return out
}

// RegisterIssue describes a configured register the agent cannot read or
// decode correctly.
type RegisterIssue struct {
	Device   string
	Slave    string
	Register Register
	Problem  string
}

func (i RegisterIssue) String() string {
	return fmt.Sprintf("device=%q slave=%q register=%d name=%q: %s",
		i.Device, i.Slave, i.Register.Register, i.Register.Name, i.Problem)
}

// ValidateRegister returns why reg cannot be decoded correctly, or "" if it can.
func ValidateRegister(reg Register) string {
	if reg.Decimals != nil && (*reg.Decimals < 0 || *reg.Decimals > MaxDecimals) {
		return fmt.Sprintf("decimals=%d: must be between 0 and %d", *reg.Decimals, MaxDecimals)
	}
	switch reg.FunctionCode {
	case 1, 2:
		maxCoils, ok := maxCoilsByDatatype[reg.Datatype]
		if !ok {
			return fmt.Sprintf("datatype %q is not supported for function_code=%d", reg.Datatype, reg.FunctionCode)
		}
		if reg.Words < 1 {
			return fmt.Sprintf("words=%d: function_code=%d needs at least 1 coil", reg.Words, reg.FunctionCode)
		}
		if maxCoils > 0 && reg.Words > maxCoils {
			return fmt.Sprintf("words=%d: datatype %q holds at most %d coils", reg.Words, reg.Datatype, maxCoils)
		}
		return ""
	case 0, 3, 4:
		minWords, ok := minWordsByDatatype[reg.Datatype]
		if !ok {
			return fmt.Sprintf("unknown datatype %q", reg.Datatype)
		}
		if reg.Words < minWords {
			return fmt.Sprintf("words=%d: datatype %q needs at least %d", reg.Words, reg.Datatype, minWords)
		}
		return ""
	default:
		return fmt.Sprintf("unsupported function_code=%d", reg.FunctionCode)
	}
}

// validateRequest returns why reg cannot be asked to slave, or "" if it can.
// Out of range numbers would be cut to 8 or 16 bits and read something else.
func validateRequest(slave Slave, reg Register) string {
	if slave.SlaveID < 0 || slave.SlaveID > 255 {
		return fmt.Sprintf("slave_id=%d: must be between 0 and 255", slave.SlaveID)
	}
	if limit := maxQuantity(reg.FunctionCode); reg.Words > limit {
		return fmt.Sprintf("words=%d: one request reads at most %d", reg.Words, limit)
	}
	first := reg.Register - slave.Offset
	if last := first + reg.Words - 1; first < 0 || last > 65535 {
		return fmt.Sprintf("offset=%d: addresses %d to %d are not between 0 and 65535", slave.Offset, first, last)
	}
	return ""
}

// ValidateDevice returns the problems of the settings of a device that do not
// depend on its registers.
func ValidateDevice(dev Device) []string {
	var problems []string
	if strings.TrimSpace(dev.IP) == "" {
		problems = append(problems, "ip is missing")
	}
	if dev.Port < 0 || dev.Port > 65535 {
		problems = append(problems, fmt.Sprintf("port=%d: must be between 1 and 65535", dev.Port))
	}
	if _, known := dev.transportMode(); !known {
		problems = append(problems, fmt.Sprintf("mode=%q is unknown; tcp is used", dev.Mode))
	}
	if dev.TimeoutRetries != nil && *dev.TimeoutRetries < 0 {
		problems = append(problems, fmt.Sprintf("timeout_retries=%d: must be 0 or more", *dev.TimeoutRetries))
	}
	if mode, known := dev.Healthcheck.onFailMode(); !known {
		problems = append(problems, fmt.Sprintf("healthcheck on_fail=%q is unknown; %s is used", dev.Healthcheck.OnFail, mode))
	}
	if policy, known := dev.Healthcheck.successPolicyMode(); !known {
		problems = append(problems, fmt.Sprintf("healthcheck success_policy=%q is unknown; %s is used", dev.Healthcheck.SuccessPolicy, policy))
	}
	return problems
}

// ValidateDevices checks every register and returns a copy of devices without
// the invalid ones, plus the list of problems found. Invalid registers are
// dropped instead of failing the whole run, so one bad entry does not stop the
// collection of every other register.
func ValidateDevices(devices Devices) (Devices, []RegisterIssue) {
	var issues []RegisterIssue
	// Copy every top-level setting (plant, source, timestamp_resolution);
	// only the device list is rebuilt.
	out := devices
	out.Devices = make([]DeviceItem, 0, len(devices.Devices))
	for _, item := range devices.Devices {
		dev := item.Device
		slaves := make([]Slave, 0, len(dev.Slaves))
		for _, slave := range dev.Slaves {
			kept := make([]Register, 0, len(slave.Registers))
			for _, reg := range slave.Registers {
				problem := ValidateRegister(reg)
				if problem == "" {
					problem = validateRequest(slave, reg)
				}
				if problem != "" {
					issues = append(issues, RegisterIssue{Device: dev.Name, Slave: slave.Name, Register: reg, Problem: problem})
					continue
				}
				kept = append(kept, reg)
			}
			slave.Registers = kept
			slaves = append(slaves, slave)
		}
		dev.Slaves = slaves
		out.Devices = append(out.Devices, DeviceItem{Device: dev})
	}
	return out, issues
}
