package main

// End-to-end tests of the postgres_readings output, run like the shadow one
// (see e2e_test.go): real agent binary, fake Modbus server, real PostgreSQL.
// Skipped unless MODBUS_AGENT_E2E_PG is set.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/atrabilis/modbus-agent/internal"
	"github.com/jackc/pgx/v5"
)

// The deployed layout: partitioned by source, then by time.
const readingsTableDDL = `
CREATE TABLE %[1]s.readings (
  source text NOT NULL, plant text NOT NULL, device text NOT NULL, subdevice text NOT NULL,
  ts timestamptz NOT NULL, record_key text NOT NULL, protocol text, tags jsonb,
  payload jsonb NOT NULL, raw bytea, collector_version text, map_hash text,
  ingested_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (source, plant, device, subdevice, ts, record_key)
) PARTITION BY LIST (source);
CREATE TABLE %[1]s.readings__inverter PARTITION OF %[1]s.readings
  FOR VALUES IN ('inverter') PARTITION BY RANGE (ts);
CREATE TABLE %[1]s.readings__inverter__all PARTITION OF %[1]s.readings__inverter
  FOR VALUES FROM ('2000-01-01') TO ('2100-01-01');
CREATE TABLE %[1]s.maps (
  map_hash text PRIMARY KEY, source text NOT NULL, content jsonb NOT NULL,
  first_seen timestamptz NOT NULL DEFAULT now()
);
-- Only the required columns: the optional ones must be skipped, not fail.
CREATE TABLE %[1]s.readings_min (
  source text NOT NULL, plant text NOT NULL, device text NOT NULL, subdevice text NOT NULL,
  ts timestamptz NOT NULL, record_key text NOT NULL, payload jsonb NOT NULL,
  PRIMARY KEY (source, plant, device, subdevice, ts, record_key)
);`

func runAgentStatus(t *testing.T, bin, configPath, envPath string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-configPath", configPath, "-envPath", envPath)
	cmd.Env = os.Environ()
	if dir := os.Getenv("MODBUS_AGENT_E2E_COVERDIR"); dir != "" {
		cmd.Env = append(cmd.Env, "GOCOVERDIR="+dir)
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

type readingsE2E struct {
	t       *testing.T
	ctx     context.Context
	conn    *pgx.Conn
	schema  string
	dir     string
	envPath string
	port    int
}

func setupReadingsE2E(t *testing.T) *readingsE2E {
	t.Helper()
	dsn := os.Getenv("MODBUS_AGENT_E2E_PG")
	if dsn == "" {
		t.Skip("MODBUS_AGENT_E2E_PG not set; skipping end-to-end test")
	}
	pgURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse MODBUS_AGENT_E2E_PG: %v", err)
	}
	password, _ := pgURL.User.Password()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })

	schema := fmt.Sprintf("e2e_r_%d", time.Now().UnixNano())
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE") })
	if _, err := conn.Exec(ctx, fmt.Sprintf(readingsTableDDL, schema)); err != nil {
		t.Fatalf("create readings tables: %v", err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(shadowTableDDL, schema+".inverter_shadow")); err != nil {
		t.Fatalf("create shadow table: %v", err)
	}

	dev := newFakeDevice()
	seedTestDevice(dev)
	dev.setHolding(1, 130, 0x7FC0, 0x0000)         // NaN as F32BE
	dev.setHolding(1, 140, 3)                      // 3 * 0.1 = 0.30000000000000004
	dev.setHolding(1, 141, f32Words(32.008156)...) // float32 that widens with noise
	port := startModbusServer(t, dev)

	dir := t.TempDir()
	env := fmt.Sprintf("E2E_PG_HOST=%s\nE2E_PG_PORT=%s\nE2E_PG_USER=%s\nE2E_PG_PASSWORD=%s\nE2E_PG_DB=%s\n",
		pgURL.Hostname(), pgURL.Port(), pgURL.User.Username(), password, strings.TrimPrefix(pgURL.Path, "/"))
	envPath := filepath.Join(dir, "agent.env")
	if err := os.WriteFile(envPath, []byte(env), 0o600); err != nil {
		t.Fatal(err)
	}
	return &readingsE2E{t: t, ctx: ctx, conn: conn, schema: schema, dir: dir, envPath: envPath, port: port}
}

// config writes an agent config with the given storage outputs (YAML list
// items; SCHEMA is replaced by the test schema).
func (e *readingsE2E) config(name, outputs string) string {
	config := fmt.Sprintf(`plant: e2e_plant
source: inverter
timestamp_resolution: 10s
devices:
  - device:
      name: inverter_block
      ip: 127.0.0.1
      port: %d
      timeout_ms: 1000
      slaves:
        - name: inv1
          slave_id: 1
          offset: 0
          modbus_registers:
            - {register: 100, function_code: 3, name: ac_voltage, words: 1, datatype: U16, gain: 0.1}
            - {register: 101, function_code: 3, name: temperature, words: 1, datatype: S16, gain: 1}
            - {register: 104, function_code: 3, name: frequency, words: 2, datatype: F32BE, gain: 1}
            - {register: 120, function_code: 3, name: model, words: 2, datatype: STR, gain: 1}
            - {register: 130, function_code: 3, name: dc_power, words: 2, datatype: F32BE, gain: 1}
            - {register: 140, function_code: 3, name: noisy, words: 1, datatype: U16, gain: 0.1}
            - {register: 141, function_code: 3, name: pt1000, words: 2, datatype: F32BE, gain: 1}
            - {register: 200, function_code: 4, name: status, words: 1, datatype: U16, gain: 1}
        - name: inv2
          slave_id: 2
          offset: 1
          modbus_registers:
            - {register: 4951, function_code: 3, name: ac_voltage, words: 1, datatype: U16, gain: 1}
storage:
  outputs:
%s`, e.port, strings.ReplaceAll(outputs, "SCHEMA", e.schema))
	path := filepath.Join(e.dir, name+".yml")
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		e.t.Fatal(err)
	}
	return path
}

const connBlock = `        host_env: E2E_PG_HOST
        port_env: E2E_PG_PORT
        user_env: E2E_PG_USER
        password_env: E2E_PG_PASSWORD
        database_env: E2E_PG_DB
`

func shadowOutput() string {
	return "    - name: local_shadow\n      type: postgres_shadow\n      postgres_shadow:\n" + connBlock +
		"        schema: SCHEMA\n        table: inverter_shadow\n"
}

func readingsOutput(name, table string) string {
	return "    - name: " + name + "\n      postgres_readings:\n" + connBlock +
		"        schema: SCHEMA\n        table: " + table + "\n"
}

func TestAgentBinaryWritesReadings(t *testing.T) {
	e := setupReadingsE2E(t)
	bin := buildAgent(t)
	configPath := e.config("both", shadowOutput()+readingsOutput("bronze", "readings")+readingsOutput("minimal", "readings_min"))

	out, err := runAgentStatus(t, bin, configPath, e.envPath)
	if err != nil {
		t.Fatalf("agent run failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, `table "`+e.schema+`"."readings_min" has no column protocol, tags, raw, collector_version, map_hash; not written`) {
		t.Fatalf("missing optional columns must be reported once\n%s", out)
	}

	type reading struct {
		subdevice, recordKey, protocol, version, mapHash string
		tags                                             map[string]string
		fields                                           map[string]interface{}
		meta                                             map[string]interface{}
		raw                                              []byte
	}
	rows, err := e.conn.Query(e.ctx, `SELECT subdevice, record_key, protocol, collector_version, map_hash, tags, payload, raw
		FROM `+e.schema+`.readings WHERE source = 'inverter' AND plant = 'e2e_plant' AND device = 'inverter_block' ORDER BY subdevice`)
	if err != nil {
		t.Fatal(err)
	}
	var got []reading
	for rows.Next() {
		var r reading
		var tags, payload []byte
		if err := rows.Scan(&r.subdevice, &r.recordKey, &r.protocol, &r.version, &r.mapHash, &tags, &payload, &r.raw); err != nil {
			t.Fatal(err)
		}
		var p struct {
			Fields map[string]interface{} `json:"fields"`
			Meta   map[string]interface{} `json:"meta"`
		}
		if err := json.Unmarshal(payload, &p); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(tags, &r.tags); err != nil {
			t.Fatal(err)
		}
		r.fields, r.meta = p.Fields, p.Meta
		got = append(got, r)
	}
	rows.Close()
	if len(got) != 2 {
		t.Fatalf("expected one reading per slave (2), got %d\n%s", len(got), out)
	}
	inv1 := got[0]
	if inv1.subdevice != "inv1" || inv1.protocol != "modbus_tcp" || inv1.meta["slave_id"] != float64(1) || inv1.tags["plant"] != "e2e_plant" {
		t.Fatalf("identity and metadata: %+v", inv1)
	}
	if !strings.HasPrefix(inv1.version, "dev+") {
		t.Fatalf("collector_version = %q, want the dev+<commit> of a plain go build", inv1.version)
	}
	want := map[string]interface{}{
		"ac_voltage": 234.5, "temperature": float64(-200), "frequency": 50.25, "model": "AB12",
		"dc_power": "NaN", "noisy": 0.3, "pt1000": 32.008156, "status": float64(7),
	}
	for name, w := range want {
		if inv1.fields[name] != w {
			t.Errorf("inv1.%s = %#v, want %#v", name, inv1.fields[name], w)
		}
	}

	// raw: the blocks that fed inv1, as read. Register 100 holds 2345 (0x0929).
	blocks, err := internal.DecodeRawBlocks(inv1.raw)
	if err != nil || len(blocks) == 0 {
		t.Fatalf("raw: %v %+v", err, blocks)
	}
	if b := blocks[0]; b.FunctionCode != 3 || b.StartAddress != 100 || b.Data[0] != 0x09 || b.Data[1] != 0x29 {
		t.Fatalf("first raw block: %+v", b)
	}

	// map_hash points to a stored map whose content gives back the hash.
	var maps int
	_ = e.conn.QueryRow(e.ctx, "SELECT count(*) FROM "+e.schema+".maps").Scan(&maps)
	if maps != 2 {
		t.Fatalf("expected one map per distinct slave map (2), got %d", maps)
	}
	// The stored map is the same JSON value the agent hashed for inv1.
	var devices internal.Devices
	if err := internal.LoadRegisters(configPath, &devices); err != nil {
		t.Fatal(err)
	}
	wantHash, wantContent := internal.SlaveMap(devices.Devices[0].Device.Slaves[0])
	if inv1.mapHash != wantHash {
		t.Fatalf("map_hash = %s, want %s", inv1.mapHash, wantHash)
	}
	var same bool
	if err := e.conn.QueryRow(e.ctx, "SELECT content = $2::jsonb FROM "+e.schema+".maps WHERE map_hash = $1", wantHash, string(wantContent)).Scan(&same); err != nil || !same {
		t.Fatalf("stored map differs from the hashed one (err %v)", err)
	}

	// The shadow written in the same run is unchanged: no rounding there.
	var shadowNoisy float64
	if err := e.conn.QueryRow(e.ctx, "SELECT (payload->'fields'->>'noisy')::float8 FROM "+e.schema+".inverter_shadow WHERE slave_name = 'inv1'").Scan(&shadowNoisy); err != nil {
		t.Fatalf("shadow row: %v", err)
	}
	raw, gain := 3.0, 0.1 // runtime product, as the agent computes it
	if shadowNoisy != raw*gain || shadowNoisy == 0.3 {
		t.Fatalf("shadow noisy = %v, want the unrounded %v", shadowNoisy, raw*gain)
	}

	var minimal int
	_ = e.conn.QueryRow(e.ctx, "SELECT count(*) FROM "+e.schema+".readings_min").Scan(&minimal)
	if minimal != 2 {
		t.Fatalf("readings_min: expected 2 rows, got %d", minimal)
	}

	// A second run in the same 10 s step updates instead of duplicating.
	var before time.Time
	_ = e.conn.QueryRow(e.ctx, "SELECT max(ingested_at) FROM "+e.schema+".readings").Scan(&before)
	if out, err := runAgentStatus(t, bin, configPath, e.envPath); err != nil {
		t.Fatalf("second run: %v\n%s", err, out)
	}
	var count int
	var after time.Time
	_ = e.conn.QueryRow(e.ctx, "SELECT count(*), max(ingested_at) FROM "+e.schema+".readings").Scan(&count, &after)
	if count != 2 && count != 4 {
		t.Fatalf("after a second run expected 2 rows (same step) or 4 (next step), got %d", count)
	}
	if !after.After(before) {
		t.Fatal("the upsert must refresh ingested_at")
	}
}

// An output that cannot start must not stop the others: the shadow is still
// written and the run exits with an error so the failure is visible.
func TestReadingsOutputFailureDoesNotStopTheShadow(t *testing.T) {
	e := setupReadingsE2E(t)
	bin := buildAgent(t)
	configPath := e.config("missing", shadowOutput()+readingsOutput("bronze", "does_not_exist"))

	out, err := runAgentStatus(t, bin, configPath, e.envPath)
	if err == nil {
		t.Fatalf("the run must exit with an error when an output cannot start\n%s", out)
	}
	if !strings.Contains(out, `ERROR: storage output "bronze" not started`) || !strings.Contains(out, "does not exist") {
		t.Fatalf("the failing output must be named with the reason\n%s", out)
	}
	var shadowRows int
	_ = e.conn.QueryRow(e.ctx, "SELECT count(*) FROM "+e.schema+".inverter_shadow").Scan(&shadowRows)
	if shadowRows != 2 {
		t.Fatalf("the shadow must still get its 2 rows, got %d\n%s", shadowRows, out)
	}
}

// A row whose source has no partition fails, and the output reports it,
// without affecting the shadow.
func TestReadingsWithoutPartitionAreReported(t *testing.T) {
	e := setupReadingsE2E(t)
	bin := buildAgent(t)
	configPath := e.config("nopart", shadowOutput()+readingsOutput("bronze", "readings"))
	cfg, _ := os.ReadFile(configPath)
	if err := os.WriteFile(configPath, []byte(strings.Replace(string(cfg), "source: inverter", "source: other_source", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := runAgentStatus(t, bin, configPath, e.envPath)
	if err != nil {
		t.Fatalf("a write failure is reported, not fatal: %v\n%s", err, out)
	}
	if !strings.Contains(out, "0 readings written, 2 failed") || !strings.Contains(out, "no partition") {
		t.Fatalf("expected the partition error to be reported\n%s", out)
	}
	var shadowRows int
	_ = e.conn.QueryRow(e.ctx, "SELECT count(*) FROM "+e.schema+".inverter_shadow").Scan(&shadowRows)
	if shadowRows != 2 {
		t.Fatalf("the shadow must still get its 2 rows, got %d", shadowRows)
	}
}
