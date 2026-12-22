package postgres_readings

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/atrabilis/modbus-agent/internal"
)

func TestBuildInsertSQL(t *testing.T) {
	full := buildInsertSQL(`"bronze"."readings"`,
		[]string{"source", "plant", "device", "subdevice", "ts", "record_key", "payload", "protocol", "raw"}, true)
	for _, want := range []string{
		`INSERT INTO "bronze"."readings" (source, plant, device, subdevice, ts, record_key, payload, protocol, raw, ingested_at)`,
		`VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, now())`,
		`ON CONFLICT (source, plant, device, subdevice, ts, record_key)`,
		`DO UPDATE SET payload = EXCLUDED.payload, protocol = EXCLUDED.protocol, raw = EXCLUDED.raw, ingested_at = now()`,
	} {
		if !strings.Contains(full, want) {
			t.Errorf("missing %q in\n%s", want, full)
		}
	}
	minimal := buildInsertSQL(`"s"."t"`, []string{"source", "plant", "device", "subdevice", "ts", "record_key", "payload"}, false)
	if strings.Contains(minimal, "ingested_at") || !strings.HasSuffix(minimal, "DO UPDATE SET payload = EXCLUDED.payload") {
		t.Errorf("without optional columns: %s", minimal)
	}
}

func TestArgsFollowColumnOrderAndEncodeJSON(t *testing.T) {
	w := &Writer{columns: []string{"source", "plant", "device", "subdevice", "ts", "record_key", "payload", "tags", "raw", "collector_version", "map_hash", "protocol"}}
	ts := time.Unix(1_800_000_000, 0)
	args, err := w.args(internal.Reading{
		Source: "pt1000", Plant: "p", Device: "d", Subdevice: "s", Timestamp: ts, RecordKey: "h1:x",
		Fields: map[string]interface{}{"t": 32.5, "n": math.NaN(), "c": 3.0},
		Meta:   map[string]interface{}{"slave_id": 1},
		Tags:   map[string]string{"plant": "p"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(args) != len(w.columns) || args[0] != "pt1000" || args[5] != "h1:x" {
		t.Fatalf("args: %#v", args)
	}
	var payload struct {
		Fields map[string]interface{} `json:"fields"`
		Meta   map[string]interface{} `json:"meta"`
	}
	if err := json.Unmarshal(args[6].(json.RawMessage), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Fields["n"] != "NaN" || payload.Fields["c"] != float64(3) || payload.Meta["slave_id"] != float64(1) {
		t.Fatalf("payload: %+v", payload)
	}
	if string(args[7].(json.RawMessage)) != `{"plant":"p"}` {
		t.Fatalf("tags: %s", args[7])
	}
	if args[8] != nil || args[9] != nil || args[10] != nil || args[11] != nil {
		t.Fatalf("empty raw, version, map hash and protocol must be NULL: %#v", args[8:])
	}
}
