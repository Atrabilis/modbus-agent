package internal

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

type Devices struct {
	Plant string `yaml:"plant"`
	// Source names the data stream this config produces (for example
	// "logger_3000"). The readings output stores it in every row and uses it
	// to route the row to its partition; the other outputs ignore it.
	Source string `yaml:"source,omitempty"`
	// TimestampResolution is the step every sample timestamp is rounded down
	// to, as a Go duration ("1m", "10s"). "0s" keeps the exact read time.
	// Rows are keyed by timestamp, so it must not be longer than the polling
	// interval or a later run in the same step overwrites the earlier one.
	TimestampResolution string       `yaml:"timestamp_resolution,omitempty"`
	Devices             []DeviceItem `yaml:"devices"`
}

// DefaultTimestampResolution matches the one-minute systemd timer.
const DefaultTimestampResolution = time.Minute

// Resolution parses TimestampResolution; empty means the default.
func (d Devices) Resolution() (time.Duration, error) {
	raw := strings.TrimSpace(d.TimestampResolution)
	if raw == "" {
		return DefaultTimestampResolution, nil
	}
	res, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("timestamp_resolution %q: %w", raw, err)
	}
	if res < 0 {
		return 0, fmt.Errorf("timestamp_resolution %q: must not be negative", raw)
	}
	return res, nil
}

type DeviceItem struct {
	Device Device `yaml:"device"`
}

type Device struct {
	Name                 string                  `yaml:"name"`
	IP                   string                  `yaml:"ip"`
	Port                 int                     `yaml:"port"`
	Mode                 string                  `yaml:"mode,omitempty"`
	TimeoutMs            int                     `yaml:"timeout_ms,omitempty"`
	TransactionIDRetries *int                    `yaml:"transaction_id_retries,omitempty"`
	TimeoutRetries       *int                    `yaml:"timeout_retries,omitempty"`
	Flags                []string                `yaml:"flags,omitempty"`
	Tags                 map[string]string       `yaml:"tags,omitempty"`
	Healthcheck          *HealthcheckConfig      `yaml:"healthcheck,omitempty"`
	ReadOptimization     *ReadOptimizationConfig `yaml:"read_optimization,omitempty"`
	Slaves               []Slave                 `yaml:"slaves"`
}

type ReadOptimizationConfig struct {
	Enabled       *bool `yaml:"enabled,omitempty"`
	MaxBlockWords int   `yaml:"max_block_words,omitempty"`
	MaxGapWords   int   `yaml:"max_gap_words,omitempty"`
}

func (d Device) TransportMode() string {
	mode, _ := d.transportMode()
	return mode
}

// transportMode also tells whether the configured mode is a known one.
func (d Device) transportMode() (mode string, known bool) {
	switch strings.ToLower(strings.TrimSpace(d.Mode)) {
	case "", "tcp", "modbus_tcp", "modbus-tcp":
		return "tcp", true
	case "rtu_over_tcp", "rtu-over-tcp", "tcp_rtu", "tcp-rtu":
		return "rtu_over_tcp", true
	default:
		return "tcp", false
	}
}

func (d Device) PollTimeout() time.Duration {
	if d.TimeoutMs <= 0 {
		return 500 * time.Millisecond
	}
	return time.Duration(d.TimeoutMs) * time.Millisecond
}

func (d Device) TransactionIDRetryCount() int {
	if d.TransactionIDRetries == nil {
		return 1
	}
	if *d.TransactionIDRetries < 0 {
		return 0
	}
	return *d.TransactionIDRetries
}

// DefaultTimeoutRetries is how many times a read without reply is sent again
// when timeout_retries is not set.
const DefaultTimeoutRetries = 1

// ReadRetryCount returns how many times a read that failed with err may be sent
// again. Only errors that another try can solve are retried.
func (d Device) ReadRetryCount(err error) int {
	retries := DefaultTimeoutRetries
	if d.TimeoutRetries != nil {
		retries = max(*d.TimeoutRetries, 0)
	}
	var foreign *foreignReplyError
	var damaged *frameError
	var exception *ExceptionError
	switch {
	case errors.As(err, &foreign):
		if d.TimeoutRetries == nil && d.TransactionIDRetries != nil {
			return d.TransactionIDRetryCount()
		}
		return max(d.TransactionIDRetryCount(), retries)
	case IsTimeout(err), closedByPeer(err), errors.As(err, &damaged):
		return retries
	case errors.As(err, &exception) && (exception.Code == exceptionBusy || exception.Code == exceptionGatewayTarget):
		return retries
	default:
		return 0
	}
}

// DefaultPort is the port registered for Modbus TCP.
const DefaultPort = 502

// Address returns the host and port to connect to.
func (d Device) Address() string {
	port := d.Port
	if port == 0 {
		port = DefaultPort
	}
	return net.JoinHostPort(d.IP, strconv.Itoa(port))
}

// maxQuantity is how many registers, or coils, one request may read (Modbus
// Application Protocol V1.1b3, 6.1 to 6.4).
func maxQuantity(functionCode int) int {
	if functionCode == fnReadCoils || functionCode == fnReadDiscreteInputs {
		return 2000
	}
	return maxModbusRegisterBlockWords
}

type HealthcheckConfig struct {
	Enabled       *bool              `yaml:"enabled,omitempty"`
	OnFail        string             `yaml:"on_fail,omitempty"`
	SuccessPolicy string             `yaml:"success_policy,omitempty"`
	Probes        []HealthcheckProbe `yaml:"probes,omitempty"`
}

type HealthcheckProbe struct {
	Name         string `yaml:"name,omitempty"`
	SlaveID      int    `yaml:"slave_id"`
	FunctionCode int    `yaml:"function_code"`
	Register     int    `yaml:"register"`
	Words        int    `yaml:"words"`
	Offset       int    `yaml:"offset,omitempty"`
	TimeoutMs    int    `yaml:"timeout_ms,omitempty"`
	Retries      int    `yaml:"retries,omitempty"`
}

func (h *HealthcheckConfig) IsEnabled() bool {
	if h == nil {
		return false
	}
	return h.Enabled == nil || *h.Enabled
}

func (h *HealthcheckConfig) OnFailMode() string {
	mode, _ := h.onFailMode()
	return mode
}

// onFailMode also tells whether the configured value is a known one.
func (h *HealthcheckConfig) onFailMode() (mode string, known bool) {
	if h == nil {
		return "skip_device", true
	}
	switch strings.ToLower(strings.TrimSpace(h.OnFail)) {
	case "", "skip_device":
		return "skip_device", true
	case "fail_run":
		return "fail_run", true
	default:
		return "skip_device", false
	}
}

func (h *HealthcheckConfig) SuccessPolicyMode() string {
	policy, _ := h.successPolicyMode()
	return policy
}

// successPolicyMode also tells whether the configured value is a known one.
func (h *HealthcheckConfig) successPolicyMode() (policy string, known bool) {
	if h == nil {
		return "any", true
	}
	switch strings.ToLower(strings.TrimSpace(h.SuccessPolicy)) {
	case "", "any":
		return "any", true
	case "all":
		return "all", true
	default:
		return "any", false
	}
}

type Slave struct {
	Name            string            `yaml:"name"`
	SlaveID         int               `yaml:"slave_id"`
	Offset          int               `yaml:"offset"`
	SkipHealthcheck bool              `yaml:"skip_healthcheck,omitempty"`
	Tags            map[string]string `yaml:"tags,omitempty"`
	Registers       []Register        `yaml:"modbus_registers"`
}

type Register struct {
	Register     int     `yaml:"register"`
	FunctionCode int     `yaml:"function_code"`
	Name         string  `yaml:"name"`
	Description  string  `yaml:"description"`
	Words        int     `yaml:"words"`
	Datatype     string  `yaml:"datatype"`
	Unit         string  `yaml:"unit"`
	Gain         float64 `yaml:"gain"`
	// Decimals overrides the rounding the readings output applies to this
	// register (see RoundValue). Unset means: derived from gain and datatype.
	Decimals *int              `yaml:"decimals,omitempty"`
	Flags    RegisterFlag      `yaml:"flags,omitempty"`
	Tags     map[string]string `yaml:"tags,omitempty"`
}

// UnmarshalYAML makes a register without gain keep the number the device sends,
// instead of multiplying it by Go's zero value. An explicit "gain: 0" stays 0.
func (r *Register) UnmarshalYAML(node *yaml.Node) error {
	type plain Register
	p := plain{Gain: 1}
	if err := node.Decode(&p); err != nil {
		return err
	}
	*r = Register(p)
	return nil
}

// RegisterFlag supports heterogeneous keys used in YAML:
//   - module_number: 16
//   - module_label: "amp/freq/unbal"
type RegisterFlag struct {
	ModuleNumber int    `yaml:"module_number"`
	ModuleLabel  string `yaml:"module_label"`
}

func LoadRegisters(path string, devices *Devices) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return yaml.Unmarshal(data, devices)
}

func ReadRegisters(client interface {
	ReadCoils(address, quantity uint16) (results []byte, err error)
	ReadDiscreteInputs(address, quantity uint16) (results []byte, err error)
	ReadHoldingRegisters(address, quantity uint16) (results []byte, err error)
	ReadInputRegisters(address, quantity uint16) (results []byte, err error)
}, reg Register, offset int) ([]byte, error) {
	address := uint16(reg.Register - offset)
	quantity := uint16(reg.Words)

	switch reg.FunctionCode {
	case 1:
		return client.ReadCoils(address, quantity)
	case 2:
		return client.ReadDiscreteInputs(address, quantity)
	case 0, 3:
		return client.ReadHoldingRegisters(address, quantity)
	case 4:
		return client.ReadInputRegisters(address, quantity)
	default:
		return nil, fmt.Errorf("unsupported function_code=%d for register %d", reg.FunctionCode, reg.Register)
	}
}

func ExpectedResponseBytes(reg Register) int {
	switch reg.FunctionCode {
	case 1, 2:
		if reg.Words <= 0 {
			return 0
		}
		return (reg.Words + 7) / 8
	default:
		return reg.Words * 2
	}
}

func DecodeResponseBytes(reg Register, resp []byte) ([]byte, error) {
	switch reg.FunctionCode {
	case 1, 2:
		return decodeCoilsResponse(reg, resp)
	default:
		return resp, nil
	}
}

func SliceRegisterBytesFromBlock(block ReadBlock, item PlannedRegisterRead, raw []byte) ([]byte, error) {
	switch item.Register.FunctionCode {
	case 1, 2:
		// FC1/FC2 responses are bit-packed bytes, so word-based offsets used for FC3/FC4 do not apply.
		// Read planning keeps FC1/FC2 registers as standalone blocks; return the exact expected byte span.
		want := ExpectedResponseBytes(item.Register)
		if want <= 0 {
			return nil, fmt.Errorf("invalid expected response size for function_code=%d at register %d", item.Register.FunctionCode, item.Register.Register)
		}
		if len(raw) < want {
			return nil, fmt.Errorf(
				"block slice out of bounds for function_code=%d register %d: want=%d len=%d",
				item.Register.FunctionCode,
				item.Register.Register,
				want,
				len(raw),
			)
		}
		return raw[:want], nil
	default:
		startWords := item.EffectiveAddress - block.StartAddress
		if startWords < 0 {
			return nil, fmt.Errorf("invalid negative slice offset for register %d", item.Register.Register)
		}
		startBytes := startWords * 2
		endBytes := startBytes + ExpectedResponseBytes(item.Register)
		if startBytes < 0 || endBytes > len(raw) {
			return nil, fmt.Errorf(
				"block slice out of bounds for register %d: start=%d end=%d len=%d",
				item.Register.Register,
				startBytes,
				endBytes,
				len(raw),
			)
		}
		return raw[startBytes:endBytes], nil
	}
}

func decodeCoilsResponse(reg Register, resp []byte) ([]byte, error) {
	if reg.Words <= 0 {
		return nil, fmt.Errorf("invalid coil quantity=%d for register %d", reg.Words, reg.Register)
	}

	var bitmask uint32
	for i := 0; i < reg.Words; i++ {
		byteIndex := i / 8
		bitIndex := uint(i % 8)
		if byteIndex >= len(resp) {
			break
		}
		if resp[byteIndex]&(1<<bitIndex) != 0 {
			bitmask |= 1 << uint(i)
		}
	}

	switch reg.Datatype {
	case "U8":
		if reg.Words > 8 {
			return nil, fmt.Errorf("datatype=%q supports at most 8 coils, got %d at register %d", reg.Datatype, reg.Words, reg.Register)
		}
		return []byte{byte(bitmask)}, nil
	case "U16", "S16":
		if reg.Words > 16 {
			return nil, fmt.Errorf("datatype=%q supports at most 16 coils, got %d at register %d", reg.Datatype, reg.Words, reg.Register)
		}
		return []byte{byte(bitmask >> 8), byte(bitmask)}, nil
	case "U32", "S32":
		return []byte{byte(bitmask >> 24), byte(bitmask >> 16), byte(bitmask >> 8), byte(bitmask)}, nil
	case "U32LE", "S32LE":
		return []byte{byte(bitmask >> 8), byte(bitmask), byte(bitmask >> 24), byte(bitmask >> 16)}, nil
	case "HEX", "STR", "UTF8":
		return resp, nil
	default:
		if reg.Words == 1 {
			return []byte{0, byte(bitmask)}, nil
		}
		return nil, fmt.Errorf("datatype=%q is not supported for function_code=%d at register %d", reg.Datatype, reg.FunctionCode, reg.Register)
	}
}

// ---------- Byte-order helpers (big-endian by byte) ----------

func U8(b []byte) uint8 {
	if len(b) == 0 {
		return 0
	}
	if len(b) == 1 {
		return uint8(b[0])
	}
	return uint8(b[len(b)-1]) // low byte
}

func U16(b []byte) uint16 {
	if len(b) < 2 {
		return 0
	}
	return uint16(b[0])<<8 | uint16(b[1])
}

func U32(b []byte) uint32 {
	if len(b) < 4 {
		return 0
	}
	return uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
}

func S16(b []byte) int16 {
	return int16(U16(b)) // two's complement
}

func S32(b []byte) int32 {
	return int32(U32(b)) // two's complement
}
func UTF8(b []byte) string {
	// Trim at the first NUL byte if present.
	if i := bytes.IndexByte(b, 0x00); i >= 0 {
		b = b[:i]
	}
	// Remove trailing NUL padding if any remains.
	b = bytes.TrimRight(b, "\x00")
	if utf8.Valid(b) {
		return string(b)
	}
	// PostgreSQL text columns reject invalid UTF-8. Replace each invalid byte
	// with U+FFFD, exactly as encoding/json does, so a string reads the same
	// whether it is written directly or through the JSON shadow payload.
	var sb strings.Builder
	for len(b) > 0 {
		r, size := utf8.DecodeRune(b)
		if r == utf8.RuneError && size == 1 {
			sb.WriteRune(utf8.RuneError)
		} else {
			sb.Write(b[:size])
		}
		b = b[size:]
	}
	return sb.String()
}

func U32LE(b []byte) uint32 {
	if len(b) < 4 {
		return 0
	}
	low := U16(b[0:2])  // first word = low
	high := U16(b[2:4]) // second word = high
	return uint32(low) | (uint32(high) << 16)
}

func S32LE(b []byte) int32 { return int32(U32LE(b)) }

func F32BE(b []byte) float32 {
	if len(b) < 4 {
		return 0
	}
	return math.Float32frombits(U32(b))
}

func U64BE(b []byte) uint64 {
	if len(b) < 8 {
		return 0
	}
	return uint64(b[0])<<56 | uint64(b[1])<<48 | uint64(b[2])<<40 | uint64(b[3])<<32 |
		uint64(b[4])<<24 | uint64(b[5])<<16 | uint64(b[6])<<8 | uint64(b[7])
}

func S64BE(b []byte) int64 {
	return int64(U64BE(b))
}

// RawHex returns the raw register bytes as a hex string (e.g. for MLD blocks).
// For 21 words this yields up to 84 hex chars. Intended for analyst interpretation.
func RawHex(b []byte) string {
	const hex = "0123456789abcdef"
	if len(b) == 0 {
		return ""
	}
	out := make([]byte, 0, len(b)*2)
	for _, c := range b {
		out = append(out, hex[c>>4], hex[c&0x0f])
	}
	return string(out)
}

// MergeTags builds the merged tag map from device, slave, and register tags (YAML).
// Order: device < slave < register. Then defaults: plant, device_name/slave_name/slave_id, unit from register.Unit,
// backward-compatible aliases device/slave, and legacy flags (module_number, module_label) if set.
// All tag values are strings.
func MergeTags(plant string, dev *Device, slave *Slave, reg *Register) map[string]string {
	out := make(map[string]string)
	for k, v := range dev.Tags {
		out[k] = v
	}
	for k, v := range slave.Tags {
		out[k] = v
	}
	for k, v := range reg.Tags {
		out[k] = v
	}
	if out["plant"] == "" && strings.TrimSpace(plant) != "" {
		out["plant"] = strings.TrimSpace(plant)
	}
	// Canonical identifiers used by the PostgreSQL writers.
	if out["device_name"] == "" && dev.Name != "" {
		out["device_name"] = dev.Name
	}
	if out["slave_name"] == "" && slave.Name != "" {
		out["slave_name"] = slave.Name
	}
	if out["slave_id"] == "" {
		out["slave_id"] = strconv.Itoa(slave.SlaveID)
	}
	// Legacy aliases; the writers still read them as fallbacks.
	if out["device"] == "" && out["device_name"] != "" {
		out["device"] = out["device_name"]
	}
	if out["slave"] == "" && out["slave_name"] != "" {
		out["slave"] = out["slave_name"]
	}
	if out["unit"] == "" && reg.Unit != "" {
		out["unit"] = reg.Unit
	}
	if reg.Flags.ModuleNumber != 0 {
		out["module_number"] = strconv.Itoa(reg.Flags.ModuleNumber)
	}
	if reg.Flags.ModuleLabel != "" {
		out["module_label"] = reg.Flags.ModuleLabel
	}
	return out
}
