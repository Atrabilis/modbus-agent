# modbus-agent

Modbus polling agent with YAML-configured storage outputs.

## Overview

The agent performs the following steps for each run:

1. Load device, slave, register, and storage configuration from YAML.
2. Poll devices over Modbus.
3. Decode register values into samples.
4. Write samples to each enabled storage output unless `--interrogateOnly` is used.

The storage configuration is independent from the polling configuration. A single polling cycle can be written to multiple outputs.

## Supported storage backends

All three write to plain PostgreSQL (TimescaleDB is not required):

- `postgres_readings` (the default when `type` is omitted): one row per source, plant, device, subdevice, timestamp and series, with the values in a JSONB `payload`, plus the bytes read, the agent version and a reference to the register map. The same table takes any collector and protocol. Contract: [`sql/readings.sql`](sql/readings.sql). See [`postgres_readings`](#postgres_readings).
- `postgres_shadow`: one row per plant, device, slave and timestamp, with all registers in a JSONB `payload`. Any device fits without changing the table. Table layout: [`sql/postgres_shadow.sql`](sql/postgres_shadow.sql).
- `postgres`: one column per register. The table must have a column for each register to store. Example: [`sql/postgres_example.sql`](sql/postgres_example.sql).

The agent does not create tables; create them first with those files.

The polling config does not depend on the output: `storage.outputs` only says where the run goes. Several outputs (hosts, tables or types) can take the same run, and each one is independent: an output that cannot start is skipped, the others are still written, and the run exits with status 1 at the end so the failure shows in systemd. The run stops at start only when no output could be started.

The old names `timescaledb_shadow` and `timescaledb` (as `type:` and as the name of the settings block) are still accepted and log a `WARNING: ... renamed to ...`. InfluxDB support was removed: an `influxdb2` output, or any unknown type, makes the agent refuse to start and `--checkConfig` fail.

## Timestamps

Every sample of a run gets the same timestamp: the start of the run rounded down to `timestamp_resolution` (top level of the config, a Go duration):

```yaml
plant: example_plant
timestamp_resolution: 1m   # default; "10s", "0s" (no rounding), ...
devices:
  ...
```

Rows are keyed by timestamp, so the resolution must not be shorter than the polling interval: two runs in the same step write the same row, and the later one overwrites the earlier. The default `1m` matches a one-minute timer.

## Polling model

The YAML configuration is logical. It defines devices, slaves, and registers as user-facing series definitions.

The polling engine may read registers in one of two ways:

- individual register reads
- block reads, where contiguous registers are grouped into a single Modbus request and then split back into the original logical registers

Block reads do not change:

- `device_name`
- `slave_name`
- tags
- field names
- storage output format

They only change how register bytes are acquired.

## Transport modes

Each device may define:

- `mode: tcp`
- `mode: rtu_over_tcp`

If `mode` is omitted, the default is `tcp`.

### `tcp`

Standard Modbus TCP.

### `rtu_over_tcp`

This mode is intended for endpoints such as NPort-style serial gateways. The agent opens a TCP socket and sends raw Modbus RTU frames with CRC over that socket.

This mode does not use local serial parameters such as baud rate or parity. Those parameters must already be configured on the remote gateway.

## Healthcheck

Each device may define an optional `healthcheck` block. Healthchecks run before normal register polling.

Example:

```yaml
healthcheck:
  enabled: true
  on_fail: "skip_device"
  success_policy: "any"
  probes:
    - function_code: 4
      register: 5036
      words: 1
      offset: 1
      timeout_ms: 500
```

### Supported fields

- `enabled`
  - optional
  - if the block exists and `enabled` is omitted, the healthcheck is considered enabled
- `on_fail`
  - `skip_device` (default)
  - `fail_run`
- `success_policy`
  - `any` (default)
  - `all`
- `probes`

Each probe supports:

- `slave_id`
  - optional
  - if omitted, the effective `slave_id` of the current slave is used
- `function_code`
- `register`
- `words`
- `offset`
- `timeout_ms`
- `retries`

### `skip_healthcheck` per slave

Each slave may define:

```yaml
skip_healthcheck: true
```

This is useful when multiple logical slaves share the same physical endpoint and a repeated probe is unnecessary.

## Poll timeout

Each device may define a Modbus request timeout:

```yaml
timeout_ms: 2500
```

If omitted, the default timeout is `500ms`. This timeout applies to normal polling reads and to the TCP connection attempts. Set it above the slowest normal reply of the device.

## Retries

A read that gets no reply is sent again:

```yaml
timeout_ms: 400
timeout_retries: 9
```

- `timeout_retries`
  - default `1`; `0` disables it
  - also applies to connections closed by the device, in reads and in healthcheck probes, to replies with a wrong checksum (`rtu_over_tcp`), and to the exceptions 6 (server busy) and 11 (no reply from the device behind the gateway). Other exceptions are final: the device answered
- `transaction_id_retries`
  - older setting, only for the case in which nothing but replies to other requests arrived. It is not needed in new configs; when both are set, the highest counts

After three blocks in a row without reply, the next ones are tried once until the device answers again, so a device that is off does not make the run much longer.

Some gateways close most connections right after the first request, and serve the few that survive at full speed. Raise `timeout_retries` for them, and set `timeout_ms` above their slowest first reply, so that the agent keeps trying until one stays open.

Some controllers lose many requests, above all when several clients poll them. A short timeout with several retries then works better than a long one, because a lost request is never answered. Check that the whole run still fits in the polling interval.

## Modbus conformance

The agent follows the *MODBUS Application Protocol Specification* V1.1b3, the *MODBUS Messaging on TCP/IP Implementation Guide* V1.0b and, for `rtu_over_tcp`, the master rules of *MODBUS over Serial Line* V1.02:

- One request at a time per connection (`NumberMaxOfClientTransaction` is 1), with one connection for the whole run. Devices of the same config with the same address take turns instead of opening several connections.
- A reply is used only if it belongs to the request. Modbus TCP: transaction id, unit, function and size; replies with another transaction id are discarded and the agent keeps waiting until the timeout. RTU: unit, function, size and checksum; what is left from an earlier request is dropped before sending the next one.
- When the device closes the connection, the agent opens it again and repeats the read once; `timeout_retries` adds more tries.
- Limits: 125 registers or 2000 coils per read, addresses 0 to 65535, `slave_id` 0 to 255. `-checkConfig` rejects anything else, and a run skips those registers.
- `port` is 502 when omitted.

RTU frames carry no transaction id. A reply that arrives after its timeout can be taken for a later one only if unit, function and size are the same, so in `rtu_over_tcp` prefer a long timeout.

Not implemented: writing (the agent only reads), several requests in flight, and file, FIFO and diagnostic functions.

## Read optimization

Each device may define an optional `read_optimization` block:

```yaml
read_optimization:
  enabled: true
  max_block_words: 125
  max_gap_words: 0
```

### Supported fields

- `enabled`
  - `true` enables block planning
  - `false` forces individual register reads
- `max_block_words`
  - maximum number of words in a planned block read
- `max_gap_words`
  - maximum allowed gap between registers when merging them into the same block
  - `0` means only contiguous ranges are merged

### Defaults

If `read_optimization` is omitted, the current defaults are:

- for `tcp`
  - `enabled: true`
  - `max_block_words: 32`
  - `max_gap_words: 0`
- for `rtu_over_tcp`
  - `enabled: true`
  - `max_block_words: 8`
  - `max_gap_words: 0`

### Protocol limits

For `function_code 3` and `function_code 4`, the Modbus protocol limits a single request to 125 registers. If a larger `max_block_words` value is configured, the planner clamps it to 125.

Some controllers accept requests of up to 125 registers but cannot send a reply longer than 255 bytes: 124 or 125 registers come back cut to a few bytes, while 123 or fewer arrive complete. The agent reports these as timeouts or as an invalid length. Set `max_block_words: 120` for them.

The current implementation does not perform shared block planning for `function_code 1` coils.

## YAML structure

The polling configuration has this high-level structure:

```yaml
plant: example_plant
source: example_logger      # required by postgres_readings, see below
devices:
  - device:
      name: example_device
      ip: 192.168.1.10
      port: 502
      mode: tcp
      healthcheck:
        enabled: true
        probes:
          - function_code: 4
            register: 5036
            words: 1
            offset: 1
            timeout_ms: 500
      read_optimization:
        enabled: true
        max_block_words: 32
        max_gap_words: 0
      slaves:
        - name: inverter_1
          slave_id: 1
          offset: 1
          modbus_registers:
            - register: 4950
              function_code: 4
              name: protocol_num
              description: Protocol number
              words: 2
              datatype: U32LE
              unit: ""
              gain: 1
              flags:
```

`source` names the data stream the config produces (usually the equipment model, e.g. `sungrow_sg250hx`); lowercase letters, digits and `_`. `postgres_readings` stores it in every row and the deployed table is partitioned by it, so all configs of the same equipment model should use the same value.

## Example: RTU over TCP

```yaml
plant: petorca
devices:
  - device:
      name: tracker
      ip: 192.168.1.23
      port: 4001
      mode: rtu_over_tcp
      healthcheck:
        enabled: true
        on_fail: "skip_device"
        success_policy: "any"
        probes:
          - function_code: 3
            register: 151
            words: 1
            offset: 0
            timeout_ms: 500
      read_optimization:
        enabled: true
        max_block_words: 125
        max_gap_words: 0
      slaves:
        - name: ncu_1
          slave_id: 1
          offset: 0
          modbus_registers:
            - register: 0
              function_code: 3
              name: tcu_num
              description: Number of active TCU devices reported by the NCU
              words: 1
              datatype: U8
              unit: ""
              gain: 1
              flags:
        - name: tcu_2
          slave_id: 1
          offset: -1
          skip_healthcheck: true
          modbus_registers:
            - register: 151
              function_code: 3
              name: actual_angle_deg
              description: Tracker actual angle
              words: 1
              datatype: S16
              unit: deg
              gain: 0.1
              flags:
```

## Storage behavior

### `postgres_readings`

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
| `payload` | `{"fields": {register name: value}, "meta": {"slave_id": n}}`; names are normalized as in the shadow and `raw_*` registers are left out (the bytes are in `raw`) |
| `raw` | the Modbus responses the row was decoded from, format below |
| `collector_version` | the agent version, see [Version](#version) |
| `map_hash` | the register map that decoded the row |
| `ingested_at` | time of the last write of the row |

The key is `(source, plant, device, subdevice, ts, record_key)`. A second write of the same key replaces the values and refreshes `ingested_at`: the last value wins.

**Rounding.** Values are rounded to what the register can carry, so `3 * 0.1` is stored as `0.3`, not `0.30000000000000004`:

- integer types: as many decimals as `gain` has when written out (`gain: 0.1` → 1, `0.01` → 2, `1` → 0);
- `F32BE`: the shortest decimal that reads back as the same 32-bit float (a sensor sending `32.008156` is stored as `32.008156`, not `32.00815582275391`);
- a register can set its own number of decimals with `decimals: n`;
- text, 64-bit integers, NaN and infinity are not changed.

Only this output rounds; `postgres` and `postgres_shadow` keep storing the computed value.

**`raw`.** All integers big-endian. Byte 0 is the format (`0x01`), then one entry per block read for the row:

| Bytes | Field |
|---|---|
| 1 | function code |
| 2 | start address as sent on the wire (after the slave `offset`) |
| 2 | quantity, registers or coils |
| 2 | data length `n` |
| n | data bytes, as received |

`raw` is `NULL` when nothing was read. With it, a row can be decoded again after a wrong `gain` or datatype is corrected.

**Register maps.** `map_hash` is `m1:` + the first 16 bytes of sha256, in hex, over a canonical JSON of the slave's `offset` and, per register, address, function code, words, datatype, gain, `decimals` and name. Connection settings, slave name and id, descriptions and `storage` do not count: two slaves with the same map share the hash. The first time a hash is seen, the output stores the map in the maps table (`maps_table`, default `maps`, same schema) as JSONB.

**Table check.** When the output starts, it reads the table layout:

- the six key columns and `payload`, plus a primary key or unique index on the six, are required: without them the output does not start;
- `protocol`, `tags`, `raw`, `collector_version`, `map_hash` and `ingested_at` are optional: a missing one is reported once (`WARNING: ... has no column ...; not written`) and the rest is written;
- other columns are allowed if they are nullable or have a default;
- without a usable maps table, maps are not stored and a warning says so.

**Writes.** All rows of the run go in one batch. If the batch fails, each row is retried alone, so one bad row (for example a source with no partition in a partitioned table) does not lose the others; the log line `Output <name>: N readings written, M failed` gives the count and up to five errors are printed.

```yaml
storage:
  outputs:
    - name: local_bronze
      postgres_readings:          # type: postgres_readings can be omitted
        host_env: PG_HOST_LOCAL
        port_env: PG_PORT_LOCAL
        user_env: PG_USER_LOCAL
        password_env: PG_PASSWORD_LOCAL
        database_env: PG_DB_LOCAL
        schema: bronze            # default
        table: readings           # default
        maps_table: maps          # default
```

### `postgres`

The `postgres` writer uses:

- `INSERT ... ON CONFLICT (ts, device_name, slave_name) DO UPDATE`

This means multiple fields for the same timestamp and logical series can be merged into a single row.

If a register read or decode fails:

- that field is not included in the sample
- if the row does not exist yet, the corresponding column remains `NULL`
- if the row already exists, the column is not overwritten

The writer does not discard the full row because of a single failed field.

If a register does not have a matching column in the target table:

- the column is ignored
- a warning is emitted once per missing column (`ignoring unknown column ...`)
- the remaining columns are still written

Tags are never separate columns. When the table has `flags` (JSONB) and `series_key` columns, the tags other than the identity ones (`device_name`, `slave_name`, `slave_id`, `unit`, ...) go into `flags`, and `series_key` is a hash of them; read the plant with `flags->>'plant'`. See [`sql/postgres_example.sql`](sql/postgres_example.sql).

For the `postgres` and `postgres_shadow` outputs:

- required tags are `device_name`, `slave_name`, and `slave_id`
- top-level `plant` is propagated as a `plant` tag unless overridden
- legacy aliases `device` and `slave` are still preserved
- `unit` is not written
- `raw_*` fields are omitted

Column ordering in PostgreSQL is not relevant. Inserts are generated by column name.

### `postgres_shadow`

The `postgres_shadow` backend writes one row per:

- `plant`
- `device_name`
- `slave_name`
- `ts`

The row contains:

- fixed columns: `plant`, `ts`, `device_name`, `slave_name`, `series_key`
- a `payload` JSONB document with:
  - `slave_id`
  - `series_key`
  - `flags`
  - normalized non-raw fields

### How values are represented

| Situation | What is stored |
|---|---|
| The register read or decode fails | Nothing for that field: the column stays `NULL` (aggregates such as `avg`/`max` ignore it) |
| The device sends its own "no value" marker (for example SMA/SunSpec `0x8000` for `int16`, `0xFFFFFFFF` for `uint32`) | The decoded value as-is, after `gain`. The agent does not translate device sentinels; exclude them in queries, e.g. `avg(nullif(col, -2147483648))` |
| A float register (`F32BE`) is IEEE NaN or infinity | `postgres_shadow`: sent in the JSON payload as the strings `"NaN"`, `"Infinity"` or `"-Infinity"`, which PostgreSQL turns into the same `double precision` values. `postgres`: written directly as a float |
| The datatype is not supported | Nothing for that field; the run log shows `unknown datatype="..."` (with config validation, the register is skipped at load time) |
| A text register (`STR`, `UTF8`) has bytes that are not valid UTF-8 | Each invalid byte becomes U+FFFD (`\uFFFD`), the same replacement `encoding/json` applies, so the text is identical through every storage output and PostgreSQL accepts it |

JSON cannot represent NaN or infinity. Before this mapping, one such value made the whole shadow row fail to encode and every field of that device and timestamp was lost.

Note that a sentinel scaled by `gain` is no longer exactly the type's edge value: `0x8000` with `gain: 0.1` is stored as `-3276.8`.

### Storage output example

```yaml
storage:
  outputs:
    - name: "local_shadow"
      type: "postgres_shadow"
      enabled: true
      postgres_shadow:
        host_env: "PG_HOST_LOCAL"
        port_env: "PG_PORT_LOCAL"
        user_env: "PG_USER_LOCAL"
        password_env: "PG_PASSWORD_LOCAL"
        database_env: "PG_DB_LOCAL"
        schema: "edge"
        table: "diris_i35_shadow"
```

## Execution

Normal run:

```bash
go run ./cmd \
  --configPath /path/to/config.yml \
  --envPath /path/to/modbus-agent.env
```

Read-only run:

```bash
go run ./cmd \
  --configPath /path/to/config.yml \
  --envPath /path/to/modbus-agent.env \
  --interrogateOnly
```

When `--interrogateOnly` is used, the agent polls and decodes values but does not write to any configured storage output.

Version:

```bash
modbus-agent -version
```

Configuration check (no dotenv file, no network):

```bash
go run ./cmd --configPath /path/to/config.yml --checkConfig
```

It exits with status 0 when every register can be decoded and 1 otherwise, printing one `INVALID ...` line per problem. Deploy tooling should run it before installing a config, so a typo fails the deploy instead of silently dropping data.

### Register validation

Every register is checked when the config is loaded:

- `datatype` must be one the decoder supports (case-sensitive): `U8`, `U16`, `S16`, `U32`, `S32`, `U32LE`, `S32LE`, `F32BE`, `U64BE`, `S64BE`, `STR`, `UTF8`, `HEX`.
- `function_code` must be 0, 1, 2, 3 or 4 (0 reads holding registers, like 3).
- For function codes 0, 3 and 4, `words` must cover the datatype: 2 for 32-bit types, 4 for 64-bit types, at least 1 otherwise.
- For function codes 1 and 2, `words` is the number of coils/inputs: at least 1, at most 8 for `U8`, 16 for `U16`/`S16` and 32 for the 32-bit types; floats and 64-bit types cannot hold coils.

`decimals`, when set, must be between 0 and 15.

In a normal run an invalid register is skipped with `WARNING: skipping invalid register ...` once per run and the rest of the device is still read. With `--checkConfig` the same problems make the check fail.

## Version

Each run prints `modbus-agent <version>` first, and `postgres_readings` writes the same text to `collector_version`. Nobody edits it by hand:

- `-X main.version=<label>` at build time gives the label: the release workflow passes the release tag (`v1.1.0`) and [`build.sh`](build.sh) passes `git describe --tags --long --dirty --match 'v*'` (`v1.0.1-3-g2a7370e`, 3 commits after `v1.0.1`);
- Go stores the commit and whether the tree had uncommitted changes in the binary; a label without the commit gets it appended (`v1.1.0+2367631436ef`), changes add `.dirty` or keep git's `-dirty`;
- a plain `go build` gives `dev+<commit>`.

`modbus-agent -version` also prints the full commit, its date and the Go version. Deployments should refuse a `dev` or dirty binary.

To build both Linux binaries with `SHA256SUMS`:

```bash
./build.sh            # into dist/
```

## End-of-run counters

At the end of each run, the agent prints:

- `Total Modbus requests`
- `Failed/timeout Modbus requests`
- `Time taken`

`Total Modbus requests` counts physical Modbus requests, including:

- healthcheck probes
- individual register reads
- block reads

It does not count logical fields or emitted samples.

## Testing

```bash
go vet ./...
go test ./...
```

`cmd/poll_test.go` runs `pollDevice` against fake Modbus endpoints on `127.0.0.1`: the server from `github.com/simonvetter/modbus` (a test-only dependency) for values, exceptions, timeouts and healthchecks, and two minimal servers written in the test for a response with the wrong transaction id and for RTU over TCP.

`cmd/e2e_test.go` builds the agent binary and runs it like the systemd timer does, against the fake Modbus server and a real PostgreSQL, then checks the rows written to a shadow table with the production layout. It is skipped unless `MODBUS_AGENT_E2E_PG` points to a PostgreSQL server:

```bash
docker run -d --rm --name modbus-agent-e2e-pg -e POSTGRES_PASSWORD=e2e -p 127.0.0.1:55432:5432 postgres:17.9
MODBUS_AGENT_E2E_PG=postgres://postgres:e2e@127.0.0.1:55432/postgres go test ./cmd
docker stop modbus-agent-e2e-pg
```

`cmd/e2e_readings_test.go` does the same for `postgres_readings`, against a table partitioned by source and time as deployed: identity, tags, metadata, rounding, `raw` decoded back, the stored map, the upsert, a table with only the required columns, a missing table (the shadow is still written and the run exits with 1) and a source without partition (reported per row).

To measure coverage of both the tests and the binary run (this is what CI does):

```bash
mkdir -p /tmp/unitcov /tmp/e2ecov /tmp/allcov
MODBUS_AGENT_E2E_COVERDIR=/tmp/e2ecov go test -cover -coverpkg=./... ./... -args -test.gocoverdir=/tmp/unitcov
go tool covdata merge -i=/tmp/unitcov,/tmp/e2ecov -o=/tmp/allcov
go tool covdata percent -i=/tmp/allcov
```

`cmd/decode_test.go` checks every supported datatype against an independent oracle (`encoding/binary` and Go's own conversions): the whole 8- and 16-bit domains, boundary values for 32- and 64-bit types, float special values, every `gain` used in production, short buffers and text types. Plain `go test` runs the fuzz targets' seed corpus; to explore further:

```bash
go test -run '^$' -fuzz='^FuzzDecode32$' -fuzztime=30s ./cmd
go test -run '^$' -fuzz='^FuzzDecode64$' -fuzztime=30s ./cmd
go test -run '^$' -fuzz='^FuzzDecodeText$' -fuzztime=30s ./cmd
```

`FuzzDecodeText` compares the text decoder with an `encoding/json` round trip for arbitrary bytes.

The tests document current behavior that callers should know about: a buffer shorter than the datatype needs decodes as `0`, NaN and infinity are returned as valid floats, and 64-bit integers are exact only up to 2^53 because values are returned as `float64`.

## License

MIT. See [LICENSE](LICENSE).
