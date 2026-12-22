package internal

import (
	"bytes"
	"testing"
)

func TestRawBlocksRoundTrip(t *testing.T) {
	in := []*RawBlock{
		{FunctionCode: 3, StartAddress: 100, Quantity: 2, Data: []byte{0x09, 0x29, 0xFF, 0x38}},
		{FunctionCode: 1, StartAddress: 0, Quantity: 8, Data: []byte{0x05}},
		{FunctionCode: 4, StartAddress: 65535, Quantity: 1, Data: []byte{0x00, 0x07}},
	}
	raw := EncodeRawBlocks(in)
	if raw[0] != RawFormatModbusV1 {
		t.Fatalf("format byte = %#x", raw[0])
	}
	if want := 1 + 3*7 + 4 + 1 + 2; len(raw) != want {
		t.Fatalf("encoded length %d, want %d", len(raw), want)
	}
	out, err := DecodeRawBlocks(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != len(in) {
		t.Fatalf("decoded %d blocks, want %d", len(out), len(in))
	}
	for i := range in {
		if out[i].FunctionCode != in[i].FunctionCode || out[i].StartAddress != in[i].StartAddress ||
			out[i].Quantity != in[i].Quantity || !bytes.Equal(out[i].Data, in[i].Data) {
			t.Errorf("block %d: got %+v, want %+v", i, out[i], *in[i])
		}
	}
}

func TestRawBlocksEmptyAndInvalid(t *testing.T) {
	if EncodeRawBlocks(nil) != nil {
		t.Error("no blocks must encode to nil (stored as NULL)")
	}
	if _, err := DecodeRawBlocks([]byte{0x02}); err == nil {
		t.Error("unknown format must be rejected")
	}
	if _, err := DecodeRawBlocks([]byte{0x01, 3, 0, 100}); err == nil {
		t.Error("truncated header must be rejected")
	}
	if _, err := DecodeRawBlocks([]byte{0x01, 3, 0, 100, 0, 1, 0, 2, 0xAA}); err == nil {
		t.Error("truncated data must be rejected")
	}
}
