package internal

import (
	"encoding/binary"
	"fmt"
)

// RawFormatModbusV1 is the first byte of a raw value written by EncodeRawBlocks.
const RawFormatModbusV1 = 0x01

// RawBlock is one Modbus read exactly as it came off the wire: the function
// code, the protocol address it started at (after the slave offset), how many
// registers or coils were requested and the response data bytes.
type RawBlock struct {
	FunctionCode int
	StartAddress int
	Quantity     int
	Data         []byte
}

// EncodeRawBlocks packs blocks into the raw format stored by the readings
// output. Format 1, all integers big-endian:
//
//	byte    format = 0x01
//	repeat:
//	  u8    function code
//	  u16   start address (protocol address, after the slave offset)
//	  u16   quantity (registers for FC 3/4, coils or inputs for FC 1/2)
//	  u16   data length in bytes
//	  data  response data bytes
//
// The map that names the values is identified by the row's map_hash.
func EncodeRawBlocks(blocks []*RawBlock) []byte {
	if len(blocks) == 0 {
		return nil
	}
	size := 1
	for _, b := range blocks {
		size += 7 + len(b.Data)
	}
	out := make([]byte, 0, size)
	out = append(out, RawFormatModbusV1)
	for _, b := range blocks {
		out = append(out, byte(b.FunctionCode))
		out = binary.BigEndian.AppendUint16(out, uint16(b.StartAddress))
		out = binary.BigEndian.AppendUint16(out, uint16(b.Quantity))
		out = binary.BigEndian.AppendUint16(out, uint16(len(b.Data)))
		out = append(out, b.Data...)
	}
	return out
}

// DecodeRawBlocks reverses EncodeRawBlocks.
func DecodeRawBlocks(raw []byte) ([]RawBlock, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if raw[0] != RawFormatModbusV1 {
		return nil, fmt.Errorf("raw format %#x is not supported", raw[0])
	}
	var blocks []RawBlock
	rest := raw[1:]
	for len(rest) > 0 {
		if len(rest) < 7 {
			return nil, fmt.Errorf("truncated block header (%d bytes left)", len(rest))
		}
		n := int(binary.BigEndian.Uint16(rest[5:7]))
		if len(rest) < 7+n {
			return nil, fmt.Errorf("truncated block data: want %d bytes, have %d", n, len(rest)-7)
		}
		blocks = append(blocks, RawBlock{
			FunctionCode: int(rest[0]),
			StartAddress: int(binary.BigEndian.Uint16(rest[1:3])),
			Quantity:     int(binary.BigEndian.Uint16(rest[3:5])),
			Data:         append([]byte(nil), rest[7:7+n]...),
		})
		rest = rest[7+n:]
	}
	return blocks, nil
}
