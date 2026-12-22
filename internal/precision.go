package internal

import (
	"math"
	"strconv"
	"strings"
)

// float32Datatypes are decoded from an IEEE 754 single-precision value. Their
// resolution is the float's own, not the gain's.
var float32Datatypes = map[string]bool{"F32BE": true}

// GainDecimals returns how many decimal places a value can have after an
// integer register is multiplied by gain: the decimal places of gain as written
// (1 -> 0, 0.1 -> 1, 0.01 -> 2, 1.5 -> 1, 5 -> 0).
func GainDecimals(gain float64) int {
	if gain == 0 || math.IsNaN(gain) || math.IsInf(gain, 0) {
		return 0
	}
	s := strconv.FormatFloat(math.Abs(gain), 'f', -1, 64)
	if i := strings.IndexByte(s, '.'); i >= 0 {
		return len(s) - i - 1
	}
	return 0
}

// RoundValue rounds a decoded value to the resolution the device actually
// delivers, dropping the binary floating-point noise of the gain
// multiplication (0.1 * 3 = 0.30000000000000004 -> 0.3):
//   - reg.Decimals, when set, wins;
//   - 32-bit float datatypes keep the shortest decimal that reads back as the
//     same float32 (32.008155822753906 -> 32.008156);
//   - integer datatypes keep the decimal places of the gain (GainDecimals).
//
// Non-numeric values, NaN and infinities are returned unchanged.
func RoundValue(reg Register, v interface{}) interface{} {
	x, ok := v.(float64)
	if !ok || math.IsNaN(x) || math.IsInf(x, 0) {
		return v
	}
	if reg.Decimals != nil {
		return roundDecimals(x, *reg.Decimals)
	}
	if float32Datatypes[reg.Datatype] {
		// FormatFloat with bitSize 32 converts x to float32 and prints the
		// shortest decimal that parses back to that float32.
		f, err := strconv.ParseFloat(strconv.FormatFloat(x, 'g', -1, 32), 64)
		if err != nil || math.IsInf(f, 0) {
			return x
		}
		return f
	}
	return roundDecimals(x, GainDecimals(reg.Gain))
}

// MaxDecimals is the most decimals a value is rounded to; float64 carries
// about 15-17 significant digits, so more would not change anything.
const MaxDecimals = 15

func roundDecimals(x float64, decimals int) float64 {
	if decimals < 0 {
		decimals = 0
	}
	if decimals > MaxDecimals {
		return x
	}
	p := math.Pow10(decimals)
	r := math.Round(x*p) / p
	if math.IsInf(r, 0) || math.IsNaN(r) {
		return x
	}
	return r
}
