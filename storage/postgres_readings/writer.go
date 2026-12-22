// Package postgres_readings writes the generic readings model to a PostgreSQL
// table with the layout documented in sql/readings.sql: one row per
// subdevice, timestamp and series, keyed by
// (source, plant, device, subdevice, ts, record_key).
package postgres_readings

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/atrabilis/modbus-agent/internal"
	"github.com/atrabilis/modbus-agent/storage/postgres_shadow"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const backendType = "postgres_readings"

// keyColumns identify a row; the table needs a unique constraint on exactly
// these columns for the upsert.
var keyColumns = []string{"source", "plant", "device", "subdevice", "ts", "record_key"}

// optionalColumns are written when the table has them and skipped, with one
// warning, when it does not.
var optionalColumns = []string{"protocol", "tags", "raw", "collector_version", "map_hash"}

const writeTimeout = 60 * time.Second

type Writer struct {
	name      string
	available bool

	target     string // quoted schema.table
	mapsTarget string // quoted schema.maps_table, empty when maps are not stored

	pool *pgxpool.Pool

	columns   []string // insert columns, in argument order
	insertSQL string
	mapsSQL   string
}

// NewWriter connects to the database and checks the target table against the
// readings contract. A table that cannot take the rows (missing, without a
// required column or without the unique key) is an error, so the caller can
// skip this output without stopping the others. An unreachable server is not:
// the writer is returned unavailable, as the other outputs do.
func NewWriter(name string, cfg Config) (*Writer, error) {
	if err := cfg.Validate(name); err != nil {
		return nil, err
	}
	cfg = cfg.WithDefaults()

	env := map[string]string{}
	for _, key := range []string{cfg.HostEnv, cfg.PortEnv, cfg.UserEnv, cfg.PasswordEnv, cfg.DatabaseEnv} {
		v := os.Getenv(key)
		if key != cfg.PasswordEnv {
			v = strings.TrimSpace(v)
		}
		if v == "" {
			return nil, fmt.Errorf("env %s is empty", key)
		}
		env[key] = v
	}
	connString := fmt.Sprintf(
		"postgres://%s:%s@%s:%s/%s",
		url.QueryEscape(env[cfg.UserEnv]),
		url.QueryEscape(env[cfg.PasswordEnv]),
		env[cfg.HostEnv],
		env[cfg.PortEnv],
		url.QueryEscape(env[cfg.DatabaseEnv]),
	)
	pool, err := pgxpool.New(context.Background(), connString)
	if err != nil {
		return nil, fmt.Errorf("creating postgres pool for output %q: %w", name, err)
	}

	w := &Writer{
		name:   name,
		target: pgx.Identifier{cfg.Schema, cfg.Table}.Sanitize(),
		pool:   pool,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		fmt.Printf("WARNING: storage output %q (type=%s) is not reachable: %v\n", name, backendType, err)
		return w, nil
	}

	if err := w.prepare(ctx, cfg); err != nil {
		pool.Close()
		return nil, fmt.Errorf("storage output %q (type=%s): %w", name, backendType, err)
	}
	w.available = true
	fmt.Printf("Storage output %q (type=%s) is reachable; writing to %s\n", name, backendType, w.target)
	return w, nil
}

type columnInfo struct {
	notNull    bool
	hasDefault bool
}

func tableColumns(ctx context.Context, pool *pgxpool.Pool, schema, table string) (map[string]columnInfo, error) {
	rows, err := pool.Query(ctx, `
		SELECT a.attname, a.attnotnull, a.atthasdef
		FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')
		  AND a.attnum > 0 AND NOT a.attisdropped`, schema, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols := map[string]columnInfo{}
	for rows.Next() {
		var name string
		var info columnInfo
		if err := rows.Scan(&name, &info.notNull, &info.hasDefault); err != nil {
			return nil, err
		}
		cols[name] = info
	}
	return cols, rows.Err()
}

// hasUniqueKey reports whether the table has a unique index (or primary key)
// on exactly cols, which ON CONFLICT (cols) needs.
func hasUniqueKey(ctx context.Context, pool *pgxpool.Pool, schema, table string, cols []string) (bool, error) {
	rows, err := pool.Query(ctx, `
		SELECT array_agg(a.attname::text ORDER BY a.attname)
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
		WHERE n.nspname = $1 AND c.relname = $2 AND i.indisunique AND i.indpred IS NULL
		GROUP BY i.indexrelid`, schema, table)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	want := append([]string(nil), cols...)
	sort.Strings(want)
	for rows.Next() {
		var got []string
		if err := rows.Scan(&got); err != nil {
			return false, err
		}
		if strings.Join(got, ",") == strings.Join(want, ",") {
			return true, nil
		}
	}
	return false, rows.Err()
}

func (w *Writer) prepare(ctx context.Context, cfg Config) error {
	cols, err := tableColumns(ctx, w.pool, cfg.Schema, cfg.Table)
	if err != nil {
		return fmt.Errorf("reading the layout of %s: %w", w.target, err)
	}
	if len(cols) == 0 {
		return fmt.Errorf("table %s does not exist (see sql/readings.sql)", w.target)
	}

	required := append(append([]string(nil), keyColumns...), "payload")
	var missing []string
	for _, c := range required {
		if _, ok := cols[c]; !ok {
			missing = append(missing, c)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("table %s lacks required columns %s (see sql/readings.sql)", w.target, strings.Join(missing, ", "))
	}

	known := map[string]bool{"payload": true, "ingested_at": true}
	for _, c := range keyColumns {
		known[c] = true
	}
	for _, c := range optionalColumns {
		known[c] = true
	}
	var blocking []string
	for name, info := range cols {
		if !known[name] && info.notNull && !info.hasDefault {
			blocking = append(blocking, name)
		}
	}
	if len(blocking) > 0 {
		sort.Strings(blocking)
		return fmt.Errorf("table %s has NOT NULL columns without default that this output does not fill: %s", w.target, strings.Join(blocking, ", "))
	}

	ok, err := hasUniqueKey(ctx, w.pool, cfg.Schema, cfg.Table, keyColumns)
	if err != nil {
		return fmt.Errorf("reading the indexes of %s: %w", w.target, err)
	}
	if !ok {
		return fmt.Errorf("table %s has no primary key or unique index on (%s)", w.target, strings.Join(keyColumns, ", "))
	}

	w.columns = append([]string(nil), required...)
	var skipped []string
	for _, c := range optionalColumns {
		if _, ok := cols[c]; ok {
			w.columns = append(w.columns, c)
		} else {
			skipped = append(skipped, c)
		}
	}
	if len(skipped) > 0 {
		fmt.Printf("WARNING: storage output %q (type=%s): table %s has no column %s; not written\n",
			w.name, backendType, w.target, strings.Join(skipped, ", "))
	}
	_, hasIngestedAt := cols["ingested_at"]
	w.insertSQL = buildInsertSQL(w.target, w.columns, hasIngestedAt)

	mapsCols, err := tableColumns(ctx, w.pool, cfg.Schema, cfg.MapsTable)
	if err != nil {
		return fmt.Errorf("reading the layout of the maps table: %w", err)
	}
	_, a := mapsCols["map_hash"]
	_, b := mapsCols["source"]
	_, c := mapsCols["content"]
	if a && b && c {
		w.mapsTarget = pgx.Identifier{cfg.Schema, cfg.MapsTable}.Sanitize()
		w.mapsSQL = "INSERT INTO " + w.mapsTarget + " (map_hash, source, content) VALUES ($1, $2, $3::jsonb) ON CONFLICT (map_hash) DO NOTHING"
	} else {
		fmt.Printf("WARNING: storage output %q (type=%s): maps table %s.%s not found or incomplete; register maps are not stored\n",
			w.name, backendType, cfg.Schema, cfg.MapsTable)
	}
	return nil
}

func buildInsertSQL(target string, columns []string, hasIngestedAt bool) string {
	insertCols := append([]string(nil), columns...)
	values := make([]string, 0, len(columns)+1)
	for i := range columns {
		values = append(values, fmt.Sprintf("$%d", i+1))
	}
	if hasIngestedAt {
		insertCols = append(insertCols, "ingested_at")
		values = append(values, "now()")
	}
	isKey := map[string]bool{}
	for _, c := range keyColumns {
		isKey[c] = true
	}
	var set []string
	for _, c := range columns {
		if !isKey[c] {
			set = append(set, c+" = EXCLUDED."+c)
		}
	}
	if hasIngestedAt {
		set = append(set, "ingested_at = now()")
	}
	return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) DO UPDATE SET %s",
		target, strings.Join(insertCols, ", "), strings.Join(values, ", "),
		strings.Join(keyColumns, ", "), strings.Join(set, ", "))
}

func (w *Writer) Name() string {
	if w == nil {
		return ""
	}
	return w.name
}

func (w *Writer) Available() bool {
	return w != nil && w.available
}

// args returns the insert arguments of r, in w.columns order.
func (w *Writer) args(r internal.Reading) ([]interface{}, error) {
	fields := make(map[string]interface{}, len(r.Fields))
	for k, v := range r.Fields {
		fields[k] = postgres_shadow.NormalizeValue(v)
	}
	payload := map[string]interface{}{"fields": fields}
	if len(r.Meta) > 0 {
		payload["meta"] = r.Meta
	}
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encoding payload: %w", err)
	}
	tags := r.Tags
	if tags == nil {
		tags = map[string]string{}
	}
	tagsJSON, err := json.Marshal(tags)
	if err != nil {
		return nil, fmt.Errorf("encoding tags: %w", err)
	}

	args := make([]interface{}, 0, len(w.columns))
	for _, c := range w.columns {
		switch c {
		case "source":
			args = append(args, r.Source)
		case "plant":
			args = append(args, r.Plant)
		case "device":
			args = append(args, r.Device)
		case "subdevice":
			args = append(args, r.Subdevice)
		case "ts":
			args = append(args, r.Timestamp.UTC())
		case "record_key":
			args = append(args, r.RecordKey)
		case "payload":
			args = append(args, json.RawMessage(payloadJSON))
		case "protocol":
			args = append(args, nullIfEmpty(r.Protocol))
		case "tags":
			args = append(args, json.RawMessage(tagsJSON))
		case "raw":
			if len(r.Raw) == 0 {
				args = append(args, nil)
			} else {
				args = append(args, r.Raw)
			}
		case "collector_version":
			args = append(args, nullIfEmpty(r.CollectorVersion))
		case "map_hash":
			args = append(args, nullIfEmpty(r.MapHash))
		}
	}
	return args, nil
}

func nullIfEmpty(s string) interface{} {
	if s == "" {
		return nil
	}
	return s
}

// WriteReadings upserts the readings in one round trip and returns how many
// were written and how many failed. If the batch fails, every row is retried
// on its own so one bad row does not discard the rest.
func (w *Writer) WriteReadings(readings []internal.Reading) (written, failed int) {
	if !w.Available() || len(readings) == 0 {
		return 0, 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()

	rowArgs := make([][]interface{}, 0, len(readings))
	for _, r := range readings {
		a, err := w.args(r)
		if err != nil {
			fmt.Printf("Error writing to storage output %q (type=%s): %s/%s/%s: %v\n", w.name, backendType, r.Plant, r.Device, r.Subdevice, err)
			failed++
			continue
		}
		rowArgs = append(rowArgs, a)
	}

	batch := &pgx.Batch{}
	for _, a := range rowArgs {
		batch.Queue(w.insertSQL, a...)
	}
	results := w.pool.SendBatch(ctx, batch)
	var batchErr error
	for range rowArgs {
		if _, err := results.Exec(); err != nil && batchErr == nil {
			batchErr = err
		}
	}
	if err := results.Close(); err != nil && batchErr == nil {
		batchErr = err
	}
	if batchErr == nil {
		return len(rowArgs), failed
	}

	// The batch runs as one implicit transaction: after an error nothing of it
	// was kept. Retry row by row; the upsert makes a repeat harmless.
	fmt.Printf("WARNING: storage output %q (type=%s): batch failed (%v); retrying row by row\n", w.name, backendType, batchErr)
	reported := 0
	for _, a := range rowArgs {
		if _, err := w.pool.Exec(ctx, w.insertSQL, a...); err != nil {
			failed++
			if reported < 5 {
				fmt.Printf("Error writing to storage output %q (type=%s): %v\n", w.name, backendType, err)
				reported++
			}
			continue
		}
		written++
	}
	if failed > reported {
		fmt.Printf("Error writing to storage output %q (type=%s): %d more rows failed\n", w.name, backendType, failed-reported)
	}
	return written, failed
}

// WriteMaps stores each register map once, keyed by its hash. Failures are
// reported and do not affect the readings.
func (w *Writer) WriteMaps(entries []internal.MapEntry) {
	if !w.Available() || w.mapsSQL == "" || len(entries) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	for _, e := range entries {
		if _, err := w.pool.Exec(ctx, w.mapsSQL, e.Hash, e.Source, string(e.Content)); err != nil {
			fmt.Printf("WARNING: storage output %q (type=%s): storing map %s: %v\n", w.name, backendType, e.Hash, err)
		}
	}
}

func (w *Writer) Close() {
	if w != nil && w.pool != nil {
		w.pool.Close()
	}
}
