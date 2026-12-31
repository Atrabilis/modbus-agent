# Configuration

Reference of the YAML file given with `-configPath`. A complete example is in the [README](../README.md#usage).

Keys that the agent does not know are ignored without a warning, so a misspelled key behaves as if it were missing.
`-checkConfig` checks the values, not the names of the keys.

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

| Key | Default | Meaning |
|---|---|---|
| `plant` | | Site the data belongs to. It becomes the `plant` tag |
| `source` | | Data stream, usually the equipment model. Lowercase letters, digits and `_`. Required by the `postgres_readings` output, which stores it in every row; use the same value for all the configurations of a model |
| `timestamp_resolution` | `1m` | Step the timestamps are rounded down to. See [Timestamps](#timestamps) |
| `devices` | | List of [`device`](#device) items |
| `storage` | | Where the readings go. Not needed with `-interrogateOnly`. See [`storage`](#storage) |

## `device`

Each item of `devices` has one `device` key: an address to connect to.

| Key | Default | Meaning |
|---|---|---|
| `name` | | Name stored with the data |
| `ip` | | Address of the device or gateway. Required |
| `port` | `502` | TCP port |
| `mode` | `tcp` | `tcp` for Modbus TCP; `rtu_over_tcp` for RTU frames with CRC over a TCP socket, as serial gateways in raw mode expect. Baud rate and parity are set in the gateway |
| `timeout_ms` | `500` | Time to wait for a connection or a reply. Set it above the slowest normal reply |
| `timeout_retries` | `1` | How many times a read without reply is sent again; `0` disables it. See [Retries](modbus.md#retries) |
| `transaction_id_retries` | `1` | Older setting, only for reads where nothing but replies to other requests arrived. Not needed in new files; when both are set, the highest counts |
| `tags` | | See [Tags](#tags) |
| `healthcheck` | | See [`healthcheck`](#healthcheck) |
| `read_optimization` | | See [`read_optimization`](#read_optimization) |
| `slaves` | | List of [`slaves`](#slaves) |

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

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `true` if the block exists | `false` turns the probes off |
| `on_fail` | `skip_device` | `skip_device` skips the slave and goes on; `fail_run` ends the whole run with status 1 and stores nothing, also when the device cannot be reached |
| `success_policy` | `any` | `any`: one good probe is enough. `all`: every probe must pass |
| `probes` | | List of reads. An enabled healthcheck without probes always fails |

Each probe:

| Key | Default | Meaning |
|---|---|---|
| `name` | `probe_<n>` | Name shown in the log |
| `slave_id` | that of the slave | Slave to ask |
| `function_code` | `3` | 1, 2, 3 or 4 |
| `register` | `0` | Register to read |
| `words` | `1` | How many registers or coils |
| `offset` | `0` | Subtracted from `register`. The `offset` of the slave is not applied |
| `timeout_ms` | that of the device | Time to wait for the reply |
| `retries` | `0` | Extra attempts |

## `read_optimization`

Registers that are next to each other are read with one request and split afterwards. This changes how the bytes are
read, never the names, tags or values that are stored. Coils and discrete inputs (functions 1 and 2) are always read
one by one.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `true` | `false` reads every register with its own request |
| `max_block_words` | `32` (`tcp`), `8` (`rtu_over_tcp`) | Largest block, up to 125, the protocol limit. Some devices need [less than 124](modbus.md#difficult-devices) |
| `max_gap_words` | `0` | How many registers that nobody asked for may be read to join two blocks |

## `slaves`

| Key | Default | Meaning |
|---|---|---|
| `name` | | Name stored with the data |
| `slave_id` | `0` | Modbus unit identifier, 0 to 255 |
| `offset` | `0` | Subtracted from every `register` to get the address that is sent. Use `1` when the manual counts from 1 |
| `skip_healthcheck` | `false` | Do not probe this slave. Useful when several logical slaves share one `slave_id` |
| `tags` | | See [Tags](#tags) |
| `modbus_registers` | | List of [`modbus_registers`](#modbus_registers) |

Two slaves may have the same `slave_id`, for example to give each tracker or meter behind a controller its own name.

## `modbus_registers`

| Key | Default | Meaning |
|---|---|---|
| `register` | `0` | Register number, before `offset` |
| `function_code` | `3` | 1 coils, 2 discrete inputs, 3 holding registers, 4 input registers |
| `name` | | Field name. A register without a name is read but not stored |
| `description` | | Free text; not stored |
| `words` | | Registers to read, or coils with functions 1 and 2. Required |
| `datatype` | | One of the table below, in capitals. Required |
| `unit` | | Shown in the log; not stored |
| `gain` | `0` | Factor applied to numbers. **Always set it, `1` when there is no scale:** without it every number is stored as 0. Text and `HEX` ignore it |
| `decimals` | from `gain` and `datatype` | Decimals kept by `postgres_readings`, 0 to 15. See [Rounding](storage.md#rounding) |
| `flags` | | `module_number` (integer) and `module_label` (text): shortcuts for the tags of the same name |
| `tags` | | See [Tags](#tags) |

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

`storage.outputs` is a list, and every run goes to all of them. What each output writes is in [Storage](storage.md).

| Key | Default | Meaning |
|---|---|---|
| `name` | | Name shown in the log. Required |
| `type` | `postgres_readings` | `postgres_readings`, `postgres_shadow` or `postgres` |
| `enabled` | `true` | `false` turns the output off. At least one must be enabled |
| `postgres_readings`, `postgres_shadow` or `postgres` | | Settings, in a block with the name of the type |

Settings of the block:

| Key | Default | Meaning |
|---|---|---|
| `host_env`, `port_env`, `user_env`, `password_env`, `database_env` | | Names of the environment variables with the connection values. Required, so no secret is written in this file |
| `schema` | `bronze` in `postgres_readings` | Schema of the table. Required in the other outputs |
| `table` | `readings` in `postgres_readings` | Table. Required in the other outputs |
| `maps_table` | `maps` | Only in `postgres_readings`: table for the register maps, in the same schema |

The old names `timescaledb` and `timescaledb_shadow`, as `type` and as block, mean `postgres` and `postgres_shadow`.
They still work and log a warning.

## Validation

`-checkConfig` prints one `INVALID ...` line per problem and exits with status 1 if there is any. Run it before
installing a file. It checks:

- each register: known `datatype`, supported `function_code`, enough `words` for the datatype, `decimals` between 0 and
  15, at most 125 registers or 2000 coils, addresses between 0 and 65535 and `slave_id` between 0 and 255;
- each device: `ip` present, valid `port`, known `mode`, `timeout_retries` of 0 or more;
- `timestamp_resolution`, and the outputs: known type, required keys and, for `postgres_readings`, a valid `source`.

It does not notice a missing `gain`, a missing `name` or a misspelled key.

In a normal run, an invalid register is skipped with a warning and the others are read. A problem in the outputs or in
`timestamp_resolution` stops the run.

## Timestamps

Every value of a run gets the same timestamp: the start of the run, rounded down to `timestamp_resolution`, a Go
duration such as `1m` or `10s`; `0s` does not round.

Rows are keyed by timestamp, so the resolution must not be longer than the polling interval. Otherwise, two runs fall in
the same step and the later one overwrites the earlier.
