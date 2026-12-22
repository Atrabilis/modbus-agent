package internal

import (
	"math"
	"testing"
)

func TestGainDecimals(t *testing.T) {
	cases := map[float64]int{1: 0, 0.1: 1, 0.01: 2, 0.001: 3, 0.0001: 4, 5: 0, 1.5: 1, 0.25: 2, 0: 0, -0.1: 1}
	for gain, want := range cases {
		if got := GainDecimals(gain); got != want {
			t.Errorf("GainDecimals(%v) = %d, want %d", gain, got, want)
		}
	}
}

func intPtr(v int) *int { return &v }

func TestRoundValue(t *testing.T) {
	three, tenth := 3.0, 0.1
	noisy := three * tenth // 0.30000000000000004 at run time
	if noisy == 0.3 {
		t.Fatal("test input must carry float noise")
	}
	cases := []struct {
		name string
		reg  Register
		in   interface{}
		want interface{}
	}{
		{"gain 0.1 drops float noise", Register{Datatype: "U16", Gain: 0.1}, noisy, 0.3},
		{"gain 0.01", Register{Datatype: "S32", Gain: 0.01}, 12345 * 0.01, 123.45},
		{"gain 1.5 keeps one decimal", Register{Datatype: "U16", Gain: 1.5}, 3 * 1.5, 4.5},
		{"gain 1 keeps integers", Register{Datatype: "U32", Gain: 1}, 70000.0, 70000.0},
		{"float32 widened to float64", Register{Datatype: "F32BE", Gain: 1}, float64(float32(32.008156)), 32.008156},
		{"float32 exact value", Register{Datatype: "F32BE", Gain: 1}, 50.25, 50.25},
		{"decimals override", Register{Datatype: "F32BE", Gain: 1, Decimals: intPtr(1)}, 32.08, 32.1},
		{"text unchanged", Register{Datatype: "STR", Gain: 1}, "AB12", "AB12"},
		{"64-bit integer unchanged", Register{Datatype: "U64BE", Gain: 1}, float64(1<<40 + 5), float64(1<<40 + 5)},
	}
	for _, tc := range cases {
		got := RoundValue(tc.reg, tc.in)
		if got != tc.want {
			t.Errorf("%s: RoundValue(%v) = %#v, want %#v", tc.name, tc.in, got, tc.want)
		}
	}

	nan := RoundValue(Register{Datatype: "F32BE", Gain: 1}, math.NaN())
	if f, ok := nan.(float64); !ok || !math.IsNaN(f) {
		t.Errorf("NaN must stay NaN, got %#v", nan)
	}
	inf := RoundValue(Register{Datatype: "U16", Gain: 0.1}, math.Inf(1))
	if f, ok := inf.(float64); !ok || !math.IsInf(f, 1) {
		t.Errorf("+Inf must stay +Inf, got %#v", inf)
	}
}
