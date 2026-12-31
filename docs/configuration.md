# Configuration

Reference of the YAML file given with `--config`. A complete example is in the [README](../README.md#usage).

In the tables, **Values** lists everything a key accepts. A key without a default, and not marked as required, can be left
out.

Keys that the agent does not know are ignored, with a warning in the log and in `--check-config`:

```text
WARNING: config.yml line 12: unknown key "succes_policy" in "healthcheck"; it is ignored
```

- [Top level](#top-level)
- [`device`](#device)
- [`healthcheck`](#healthcheck)
- [`read_optimization`](#read_optimization)
- [`slaves`](#slaves)
- [`modbus_registers`](#modbus_registers)
- [Tags](#tags)
- [`storage`](#storage)
- [Validation](#validation)
- [Timestamps](#timestamps)

## Top level

| Key | Values | Default | Meaning |
|---|---|---|---|
| `plant` | text | | Site the data belongs to. It becomes the `plant` tag |
| `source` | lowercase letters, digits and `_` | | Data stream, usually the equipment model, e.g. `logger_3000`. Use the same value for all the configurations of a model. Required by the `postgres_readings` output, which stores it in every row. The limit on the characters is because the names of [partitions](storage.md#postgres_readings) are built from it |
| `timestamp_resolution` | Go duration of `0s` or more: `10s`, `1m`, `1h` | `1m` | Step the timestamps are rounded down to. See [Timestamps](#timestamps) |
| `devices` | list | | List of [`device`](#device) items |
| `storage` | block | | Where the readings go. Not needed with `--read-only`. See [`storage`](#storage) |

## `device`

Each item of `devices` has one `device` key: an address to connect to.

| Key | Values | Default | Meaning |
|---|---|---|---|
| `name` | text | | Name stored with the data |
| `ip` | IP address or host name | | Address of the device or gateway. Required |
| `port` | 1 to 65535 | `502` | TCP port |
| `mode` | `tcp`, `rtu_over_tcp` | `tcp` | `tcp` for Modbus TCP; `rtu_over_tcp` for RTU frames with CRC over a TCP socket, as serial gateways in raw mode expect; baud rate and parity are set in the gateway. The old names `modbus_tcp` and `tcp_rtu` still work |
| `timeout_ms` | 1 or more | `500` | Time to wait for a connection or a reply. Set it above the slowest normal reply |
| `timeout_retries` | 0 or more | `1` | How many times a read without reply is sent again; `0` disables it. See [Retries](modbus.md#retries) |
| `transaction_id_retries` | 0 or more | `1` | Older setting, only for reads where nothing but replies to other requests arrived. Not needed in new files; when both are set, the highest counts |
| `tags` | map of texts | | See [Tags](#tags) |
| `flags` | list of texts | | Accepted in old files; it has no effect |
| `healthcheck` | block | | See [`healthcheck`](#healthcheck) |
| `read_optimization` | block | | See [`read_optimization`](#read_optimization) |
| `slaves` | list | | List of [`slaves`](#slaves) |

Devices are polled at the same time, except those with the same address and port, which take turns.

## `healthcheck`

Optional probes that run for each slave before its registers are read. A slave that fails them is skipped.

```yaml
healthcheck:
  on_fail: skip_device
  success_policy: any
  probes:
    - function_code: 4
      register: 5036
      words: 1
      offset: 1
      timeout_ms: 500
```

| Key | Values | Default | Meaning |
|---|---|---|---|
| `enabled` | `true`, `false` | `true` if the block exists | `false` turns the probes off |
| `on_fail` | `skip_device`, `fail_run` | `skip_device` | `skip_device` skips the slave and goes on; `fail_run` ends the whole run with status 1 and stores nothing, also when the device cannot be reached |
| `success_policy` | `any`, `all` | `any` | `any`: one good probe is enough. `all`: every probe must pass |
| `probes` | list | | List of reads. An enabled healthcheck without probes always fails |

Each probe:

| Key | Values | Default | Meaning |
|---|---|---|---|
| `name` | text | `probe_<n>` | Name shown in the log |
| `slave_id` | 1 to 255 | that of the slave | Slave to ask |
| `function_code` | `1`, `2`, `3`, `4` | `3` | Same as in [`modbus_registers`](#modbus_registers) |
| `register` | integer | `0` | Register to read. After subtracting `offset`, it must be between 0 and 65535 |
| `words` | 1 to 125; up to 2000 coils | `1` | How many registers or coils |
| `offset` | integer | `0` | Subtracted from `register`. The `offset` of the slave is not applied |
| `timeout_ms` | 1 or more | that of the device | Time to wait for the reply |
| `retries` | 0 or more | `0` | Extra attempts |

## `read_optimization`

Registers that are next to each other are read with one request and split afterwards. This changes how the bytes are
read, never the names, tags or values that are stored. Coils and discrete inputs (functions 1 and 2) are always read
one by one.

| Key | Values | Default | Meaning |
|---|---|---|---|
| `enabled` | `true`, `false` | `true` | `false` reads every register with its own request |
| `max_block_words` | 1 to 125 | `32` (`tcp`), `8` (`rtu_over_tcp`) | Largest block. 125 is the limit of the protocol. Some devices need [less than 124](modbus.md#difficult-devices) |
| `max_gap_words` | 0 or more | `0` | How many registers that nobody asked for may be read to join two blocks |

## `slaves`

| Key | Values | Default | Meaning |
|---|---|---|---|
| `name` | text | | Name stored with the data |
| `slave_id` | 0 to 255 | `0` | Modbus unit identifier |
| `offset` | integer | `0` | Subtracted from every `register` to get the address that is sent. Use `1` when the manual counts from 1 |
| `skip_healthcheck` | `true`, `false` | `false` | Do not probe this slave. Useful when several logical slaves share one `slave_id` |
| `tags` | map of texts | | See [Tags](#tags) |
| `modbus_registers` | list | | List of [`modbus_registers`](#modbus_registers) |

Two slaves may have the same `slave_id`, for example to give each tracker or meter behind a controller its own name.

## `modbus_registers`

| Key | Values | Default | Meaning |
|---|---|---|---|
| `register` | integer | `0` | Register number. After subtracting `offset`, it must be between 0 and 65535 |
| `function_code` | `1`, `2`, `3`, `4` | `3` | `1` coils, `2` discrete inputs, `3` holding registers, `4` input registers |
| `name` | text | | Field name. A register without a name is read but not stored |
| `description` | text | | Free text; not stored |
| `words` | 1 to 125; up to 2000 coils | | Registers to read, or coils with functions 1 and 2. Required |
| `datatype` | one of [Datatypes](#datatypes) | | How to read the bytes. Required |
| `unit` | text | | Shown in the log; not stored |
| `gain` | number | `1` | Factor applied to numbers. Text and `HEX` ignore it |
| `decimals` | 0 to 15 | from `gain` and `datatype` | Decimals kept by `postgres_readings`. See [Rounding](storage.md#rounding) |
| `flags` | block | | `module_number` (integer) and `module_label` (text): shortcuts for the tags of the same name |
| `tags` | map of texts | | See [Tags](#tags) |

### Datatypes

In capitals, as written here.

| Datatype | Minimum `words` | Content |
|---|---|---|
| `U8` | 1 | Low byte, unsigned |
| `U16`, `S16` | 1 | 16-bit integer, unsigned or signed |
| `U32`, `S32` | 2 | 32-bit integer, high word first |
| `U32LE`, `S32LE` | 2 | 32-bit integer, low word first |
| `F32BE` | 2 | IEEE 754 32-bit float, high word first |
| `U64BE`, `S64BE` | 4 | 64-bit integer, high word first. Exact up to 2^53 |
| `STR`, `UTF8` | 1 | Text, up to the first NUL byte |
| `HEX` | 1 | The bytes, as hexadecimal text |

With functions 1 and 2, `words` counts bits: at most 8 for `U8`, 16 for `U16` and `S16`, and 32 for the 32-bit
integers. The first coil is the lowest bit. `F32BE` and the 64-bit types cannot hold coils.

## Tags

`tags` is a map of text values, accepted by devices, slaves and registers. The value closest to the register wins.

```yaml
tags:
  block: west
```

The agent adds `plant`, `device_name`, `slave_name`, `slave_id` and `unit` when they are not set. The other tags, and
`plant`, identify the **series**: registers of one slave with different tags go to different rows. This is how values
that repeat per module are kept apart:

```yaml
- {register: 100, function_code: 3, name: voltage, words: 1, datatype: U16, gain: 0.1, flags: {module_number: 1}}
- {register: 200, function_code: 3, name: voltage, words: 1, datatype: U16, gain: 0.1, flags: {module_number: 2}}
```

## `storage`

`storage` has one key, `outputs`, with a list of outputs. Every run goes to all of them.

| Key | Values | Default | Meaning |
|---|---|---|---|
| `name` | text | | Name shown in the log. Required |
| `type` | `postgres_readings`, `postgres_shadow`, `postgres` | `postgres_readings` | How the rows are laid out. See [Storage](storage.md) for what each type writes |
| `enabled` | `true`, `false` | `true` | `false` turns the output off. At least one must be enabled |
| `postgres_readings`, `postgres_shadow` or `postgres` | block | | Settings, in a block with the name of the type |

Settings of the block:

| Key | Values | Default | Meaning |
|---|---|---|---|
| `host_env`, `port_env`, `user_env`, `password_env`, `database_env` | name of a variable | | Names of the environment variables with the connection values. Required, so no secret is written in this file |
| `schema` | text | `bronze` in `postgres_readings` | Schema of the table. Required in the other outputs |
| `table` | text | `readings` in `postgres_readings` | Table. Required in the other outputs |
| `maps_table` | text | `maps` | Only in `postgres_readings`: table for the register maps, in the same schema |

The old names `timescaledb` and `timescaledb_shadow`, as `type` and as block, mean `postgres` and `postgres_shadow`.
They still work and log a warning.

## Validation

`--check-config` prints one `INVALID ...` line per problem and exits with status 1 if there is any. Run it before
installing a file. It checks:

- each register: known `datatype`, supported `function_code`, enough `words` for the datatype, `decimals` between 0 and
  15, at most 125 registers or 2000 coils, addresses between 0 and 65535 and `slave_id` between 0 and 255;
- each device: `ip` present, valid `port`, known `mode`, `on_fail` and `success_policy`, `timeout_retries` of 0 or more;
- `timestamp_resolution`, and the outputs: known type, required keys and, for `postgres_readings`, a valid `source`.

An unknown key is a warning and does not change the status. A missing `name` is not noticed.

In a normal run, an invalid register is skipped with a warning and the others are read. A problem in the outputs or in
`timestamp_resolution` stops the run.

## Timestamps

Every value of a run gets the same timestamp: the start of the run, rounded down to `timestamp_resolution`, a Go
duration such as `1m` or `10s`; `0s` does not round.

Rows are keyed by timestamp, so the resolution must not be longer than the polling interval. Otherwise, two runs fall in
the same step and the later one overwrites the earlier.
