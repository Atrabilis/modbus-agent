# Storage

What each output writes. The keys that select and configure them are in [Configuration](configuration.md#storage).

| Output | One row per | Values in | Table |
|---|---|---|---|
| [`postgres_readings`](#postgres_readings) (default) | source, plant, device, slave, timestamp and series | JSONB, plus the bytes received | [`sql/readings.sql`](../sql/readings.sql) |
| [`postgres_shadow`](#postgres_shadow) | plant, device, slave, timestamp and series | JSONB | [`sql/postgres_shadow.sql`](../sql/postgres_shadow.sql) |
| [`postgres`](#postgres) | device, slave, timestamp and series | One column per register | [`sql/postgres_example.sql`](../sql/postgres_example.sql) |

Use `postgres_readings` unless you need a table with one column per register. The same table takes data of any device,
and of collectors of other protocols.

The agent does not create tables. All the outputs work with plain PostgreSQL. A **series** is a set of
[tags](configuration.md#tags).

- [When an output fails](#when-an-output-fails)
- [`postgres_readings`](#postgres_readings)
- [`postgres_shadow`](#postgres_shadow)
- [`postgres`](#postgres)
- [Names](#names)
- [How values are represented](#how-values-are-represented)

## When an output fails

Every enabled output takes the same run, and each one is independent. The agent does not keep readings for the next run.

| Situation | Result |
|---|---|
| An output cannot start: a variable is empty, or `postgres_readings` finds a table that does not [fit](#table-check) | It is skipped, the others are written, and the run exits with status 1 |
| No output can start | The run stops before reading the devices, with status 1 |
| The database cannot be reached | A warning in the log. That output loses the readings of the run, and the exit status is 0 |
| Some rows cannot be written | Reported in the log. The exit status is 0 |

## `postgres_readings`

One row per subdevice (a Modbus slave), timestamp and series:

| Column | Value |
|---|---|
| `source` | top-level `source` |
| `plant` | top-level `plant` (or the `plant` tag) |
| `device` | device `name` |
| `subdevice` | slave `name` |
| `ts` | start of the run rounded down to `timestamp_resolution`, UTC |
| `record_key` | `h1:` + sha256 of the series tags, the same algorithm as `series_key`; slaves without series tags all share one value |
| `protocol` | `modbus_tcp` or `modbus_rtu_over_tcp` |
| `tags` | the series tags, e.g. `{"plant": "...", "module_number": "5"}` |
| `payload` | `{"fields": {register name: value}, "meta": {"slave_id": n}}`; the bytes are in `raw`. See [Names](#names) |
| `raw` | the Modbus responses the row was decoded from, format below |
| `collector_version` | the agent version, see [Version](../CONTRIBUTING.md#version) |
| `map_hash` | the register map that decoded the row |
| `ingested_at` | time of the last write of the row |

The key is `(source, plant, device, subdevice, ts, record_key)`. A second write of the same key replaces the values and refreshes `ingested_at`: the last value wins.

A large table can be partitioned, for example by `source` and year, with names such as `readings__logger_3000__2026`. The
statements are in [`sql/readings.sql`](../sql/readings.sql).

### Rounding

Values are rounded to what the register can carry, so `3 * 0.1` is stored as `0.3`, not `0.30000000000000004`:

- integer types, 64-bit ones included: as many decimals as `gain` has when written out (`gain: 0.1` → 1, `0.01` → 2, `1` → 0);
- `F32BE`: the shortest decimal that reads back as the same 32-bit float (a sensor sending `32.008156` is stored as `32.008156`, not `32.00815582275391`);
- a register can set its own number of decimals with `decimals: n`;
- text, NaN and infinity are not changed.

Only this output rounds; `postgres` and `postgres_shadow` keep storing the computed value.

### `raw`

All integers big-endian. Byte 0 is the format (`0x01`), then one entry per block read for the row:

| Bytes | Field |
|---|---|
| 1 | function code |
| 2 | start address as sent on the wire (after the slave `offset`) |
| 2 | quantity, registers or coils |
| 2 | data length `n` |
| n | data bytes, as received |

`raw` is `NULL` when nothing was read. With it, a row can be decoded again after a wrong `gain` or datatype is corrected.

### Register maps

`map_hash` is `m1:` + the first 16 bytes of sha256, in hex, over a canonical JSON of the slave's `offset` and, per register, address, function code, words, datatype, unit, gain, `decimals`, module flags, tags and name. Connection settings, slave name and id, descriptions and `storage` do not count: two slaves with the same map share the hash. The first time a hash is seen, the output stores the map in the maps table (`maps_table`, default `maps`, same schema) as JSONB.

### Table check

When the output starts, it reads the table layout:

- the six key columns and `payload`, plus a primary key or unique index on the six, are required: without them the output does not start;
- `protocol`, `tags`, `raw`, `collector_version`, `map_hash` and `ingested_at` are optional: a missing one is reported once (`WARNING: ... has no column ...; not written`) and the rest is written;
- other columns are allowed if they are nullable or have a default;
- without a usable maps table, maps are not stored and a warning says so.

### Writes

All rows of the run go in one batch. If the batch fails, each row is retried alone, so one bad row (for example a source with no partition in a partitioned table) does not lose the others; the log line `Output <name>: N readings written, M failed` gives the count and up to five errors are printed.

## `postgres_shadow`

One row per plant, device, slave, timestamp and series. A second write of the same row replaces it.

| Column | Value |
|---|---|
| `plant`, `device_name`, `slave_name` | From the tags of the same name |
| `ts` | Start of the run rounded down to `timestamp_resolution`, UTC |
| `series_key` | Hash of the series tags, or `default` when there are none |
| `payload` | `{"slave_id": n, "series_key": "...", "flags": {series tags}, "fields": {register name: value}}` |

## `postgres`

One column per register. The row is found by `ts`, `device_name` and `slave_name`, plus `series_key` when the table has
that column; the table needs a unique key on them. A second write updates only the columns it brings, so a register that
failed does not erase a value already stored.

- A register without a column of its name is left out, with one warning per column. The table decides what is stored.
- `flags` (JSONB) receives the series tags, when the table has that column. Tags are never separate columns: read the
  plant with `flags->>'plant'`.
- The order of the columns does not matter.

## Names

Register names are stored in lowercase, with `_` in place of spaces and symbols: `AC Voltage (L1)` becomes
`ac_voltage_l1`. A name that starts with a digit gets the prefix `f_`, and an SQL reserved word the suffix `_col`.
Registers whose name starts with `raw_` are not stored.

## How values are represented

| Situation | What is stored |
|---|---|
| The register read or decode fails | Nothing for that field: the column stays `NULL` (aggregates such as `avg`/`max` ignore it) |
| The device sends its own "no value" marker (for example SMA/SunSpec `0x8000` for `int16`, `0xFFFFFFFF` for `uint32`) | The decoded value as-is, after `gain`. The agent does not translate device sentinels; exclude them in queries, e.g. `avg(nullif(col, -2147483648))` |
| A float register (`F32BE`) is IEEE NaN or infinity | `postgres_readings` and `postgres_shadow`: sent in the JSON payload as the strings `"NaN"`, `"Infinity"` or `"-Infinity"`, which PostgreSQL turns into the same `double precision` values. `postgres`: written directly as a float |
| The datatype is not supported | Nothing for that field; the run log shows `unknown datatype="..."` (with config validation, the register is skipped at load time) |
| A text register (`STR`, `UTF8`) has bytes that are not valid UTF-8 | Each invalid byte becomes U+FFFD (`\uFFFD`), the same replacement `encoding/json` applies, so the text is identical through every storage output and PostgreSQL accepts it |

JSON cannot represent NaN or infinity.

Note that a sentinel scaled by `gain` is no longer exactly the type's edge value: `0x8000` with `gain: 0.1` is stored as `-3276.8`.
