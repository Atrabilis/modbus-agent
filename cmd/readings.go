package main

import (
	"fmt"
	"time"

	"github.com/atrabilis/modbus-agent/internal"
	"github.com/atrabilis/modbus-agent/storage/postgres_shadow"
)

// readingsWriter is an output that takes whole readings (the generic model)
// instead of tag/field samples.
type readingsWriter interface {
	Name() string
	Available() bool
	WriteMaps(entries []internal.MapEntry)
	WriteReadings(readings []internal.Reading) (written, failed int)
	Close()
}

// buildReadings groups the samples of a run into readings: one per device,
// slave, timestamp and series, like the rows of the other PostgreSQL outputs.
// Field values are the rounded ones; raw holds every block that contributed a
// field to the reading.
func buildReadings(samples []sample, source, collectorVersion string) []internal.Reading {
	type acc struct {
		tags     map[string]string
		fields   map[string]interface{}
		ts       time.Time
		blocks   []*internal.RawBlock
		seen     map[*internal.RawBlock]bool
		slaveID  int
		mapHash  string
		protocol string
	}
	groups := map[string]*acc{}
	var order []string
	skipped := 0

	for _, s := range samples {
		if s.Field == "" {
			continue
		}
		device := firstNonEmptyTagValue(s.Tags, "device_name", "device")
		slave := firstNonEmptyTagValue(s.Tags, "slave_name", "slave")
		if device == "" || slave == "" || firstNonEmptyTagValue(s.Tags, "plant") == "" {
			skipped++
			continue
		}
		seriesKey, _ := internal.BuildSeriesMetadata(s.Tags)
		key := fmt.Sprintf("%s|%s|%s|%s", s.Timestamp.UTC().Format(time.RFC3339Nano), device, slave, seriesKey)

		g, ok := groups[key]
		if !ok {
			g = &acc{
				tags:     copyStringMap(s.Tags),
				fields:   map[string]interface{}{},
				ts:       s.Timestamp,
				seen:     map[*internal.RawBlock]bool{},
				slaveID:  s.SlaveID,
				mapHash:  s.MapHash,
				protocol: s.Protocol,
			}
			groups[key] = g
			order = append(order, key)
		} else {
			for k, v := range s.Tags {
				if v != "" && g.tags[k] == "" {
					g.tags[k] = v
				}
			}
		}
		if name, keep := postgres_shadow.PayloadFieldName(s.Field); keep {
			g.fields[name] = s.Rounded
		}
		if s.Block != nil && !g.seen[s.Block] {
			g.seen[s.Block] = true
			g.blocks = append(g.blocks, s.Block)
		}
	}
	if skipped > 0 {
		fmt.Printf("WARNING: readings: %d samples without plant/device_name/slave_name skipped\n", skipped)
	}

	readings := make([]internal.Reading, 0, len(order))
	for _, key := range order {
		g := groups[key]
		if len(g.fields) == 0 {
			continue
		}
		recordKey, flags := internal.BuildSeriesMetadata(g.tags)
		readings = append(readings, internal.Reading{
			Source:           source,
			Plant:            firstNonEmptyTagValue(g.tags, "plant"),
			Device:           firstNonEmptyTagValue(g.tags, "device_name", "device"),
			Subdevice:        firstNonEmptyTagValue(g.tags, "slave_name", "slave"),
			Timestamp:        g.ts,
			RecordKey:        recordKey,
			Protocol:         g.protocol,
			Tags:             flags,
			Fields:           g.fields,
			Meta:             map[string]interface{}{"slave_id": g.slaveID},
			Raw:              internal.EncodeRawBlocks(g.blocks),
			CollectorVersion: collectorVersion,
			MapHash:          g.mapHash,
		})
	}
	return readings
}

// registerMaps returns the distinct register maps of devices, one per hash.
func registerMaps(devices internal.Devices) []internal.MapEntry {
	seen := map[string]bool{}
	var out []internal.MapEntry
	for _, item := range devices.Devices {
		for _, slave := range item.Device.Slaves {
			hash, content := internal.SlaveMap(slave)
			if seen[hash] {
				continue
			}
			seen[hash] = true
			out = append(out, internal.MapEntry{Hash: hash, Source: devices.Source, Content: content})
		}
	}
	return out
}
