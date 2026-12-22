package internal

import (
	"regexp"
	"time"
)

// Reading is one row of the generic readings model: what one subdevice
// (a Modbus slave here) reported for one timestamp and series. Storage outputs
// that implement the readings contract write it as is.
type Reading struct {
	Source    string
	Plant     string
	Device    string
	Subdevice string
	Timestamp time.Time
	// RecordKey tells apart rows of the same subdevice and timestamp (one per
	// series); the hash of the identity tags, as series_key.
	RecordKey        string
	Protocol         string
	Tags             map[string]string
	Fields           map[string]interface{}
	Meta             map[string]interface{}
	Raw              []byte
	CollectorVersion string
	MapHash          string
}

// MapEntry is a register map as stored in the readings maps table.
type MapEntry struct {
	Hash    string
	Source  string
	Content []byte
}

var sourcePattern = regexp.MustCompile(`^[a-z0-9_]+$`)

// ValidSource reports whether s can be used as a readings source: lowercase
// letters, digits and underscores, as partition names are built from it.
func ValidSource(s string) bool {
	return sourcePattern.MatchString(s)
}

// ProtocolName returns the readings protocol value for a device transport.
func ProtocolName(dev Device) string {
	switch dev.TransportMode() {
	case "rtu_over_tcp":
		return "modbus_rtu_over_tcp"
	default:
		return "modbus_tcp"
	}
}
