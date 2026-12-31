# modbus-agent

Polls Modbus TCP and RTU-over-TCP devices described in YAML and stores the readings in PostgreSQL.

The agent runs once and exits: it reads every device of a configuration file, decodes the registers and writes the
values to one or more PostgreSQL tables, or only prints them. A timer decides how often it runs. It never writes to a
device.

- **Devices are described in YAML**, so a new model needs a register map, not new code.
- **Few requests:** neighbouring registers are read together, and devices behind the same address take turns.
- **Tolerant to bad links:** retries, healthchecks, and late replies of other requests are discarded.
- **Traceable values:** every row can keep the bytes received, the agent version and the register map that decoded it.

## Table of Contents

- [Install](#install)
- [Usage](#usage)
- [Documentation](#documentation)
- [Maintainers](#maintainers)
- [Contributing](#contributing)
- [License](#license)

## Install

Download the Linux binary (`amd64` or `arm64`) of the [latest release](https://github.com/Atrabilis/modbus-agent/releases/latest)
and check it:

```bash
arch=amd64   # or arm64, e.g. Raspberry Pi
base=https://github.com/Atrabilis/modbus-agent/releases/latest/download
curl -fL --remote-name-all "$base/modbus-agent-linux-$arch" "$base/SHA256SUMS"
sha256sum --check --ignore-missing SHA256SUMS
sudo install -m 0755 "modbus-agent-linux-$arch" /usr/local/bin/modbus-agent
modbus-agent -version
```

To build it from source, see [CONTRIBUTING.md](CONTRIBUTING.md#building).

### Dependencies

None to read devices and print their values. To store them, a PostgreSQL server; TimescaleDB is not required.

## Usage

### Read a device

No database is needed. Describe the device in `config.yml`; registers, offsets and scales come from its manual:

```yaml
plant: example_plant
source: example_inverter        # the data stream, usually the equipment model

devices:
  - device:
      name: inverter_room
      ip: 192.0.2.10
      port: 502
      slaves:
        - name: inverter_1
          slave_id: 1
          offset: 1             # subtracted from each register to get the address
          modbus_registers:
            - register: 5036
              function_code: 4
              name: grid_frequency
              words: 1
              datatype: U16
              unit: Hz
              gain: 0.1         # always set it: without gain, numbers are stored as 0
```

Then read it with `-interrogateOnly`, which prints the values and stores nothing:

```bash
modbus-agent -configPath config.yml -envPath /dev/null -interrogateOnly
```

```text
Device: inverter_room
  Slave: inverter_1
    [2026-12-31 20:18:00 +0000 UTC] grid_frequency               -> 50.100000 Hz
```

`-envPath` must name a file that exists, although this mode does not use its content; `/dev/null` is enough.

### Store the readings

**1. Create the tables** in PostgreSQL. The agent does not create them. From a clone of this repository:

```bash
psql -h 127.0.0.1 -U postgres -d postgres -f sql/readings.sql
```

**2. Add the output** to `config.yml`:

```yaml
storage:
  outputs:
    - name: local
      type: postgres_readings
      postgres_readings:        # names of environment variables, not values
        host_env: PG_HOST
        port_env: PG_PORT
        user_env: PG_USER
        password_env: PG_PASSWORD
        database_env: PG_DB
```

**3. Put the connection values** in `modbus-agent.env`:

```bash
PG_HOST=127.0.0.1
PG_PORT=5432
PG_USER=postgres
PG_PASSWORD=change-me
PG_DB=postgres
```

**4. Check the configuration and run:**

```bash
modbus-agent -configPath config.yml -checkConfig
modbus-agent -configPath config.yml -envPath modbus-agent.env
```

```text
Output local: 1 readings written, 0 failed (3.523349ms)
```

### Run it on a schedule

For example, every minute with a systemd timer:

```ini
# /etc/systemd/system/modbus-agent.service
[Unit]
Description=Modbus polling run

[Service]
Type=oneshot
ExecStart=/usr/local/bin/modbus-agent -configPath /etc/modbus-agent/config.yml -envPath /etc/modbus-agent/modbus-agent.env

# /etc/systemd/system/modbus-agent.timer
[Unit]
Description=Modbus polling every minute

[Timer]
OnCalendar=minutely
AccuracySec=1s

[Install]
WantedBy=timers.target
```

To run it more often than once a minute, lower [`timestamp_resolution`](docs/configuration.md#timestamps) too.

### CLI

| Option | Meaning |
|---|---|
| `-configPath` | Configuration file. Required |
| `-envPath` | File with the environment variables. Always pass it: the run stops if it does not exist, also with `-interrogateOnly` |
| `-checkConfig` | Validate the configuration, outputs included, and exit: status 0 if it is valid, 1 otherwise. Uses neither the network nor the environment file |
| `-interrogateOnly` | Read and print the values without storing them. Needs neither a database nor the `storage` section |
| `-version` | Print the version, the commit and the Go toolchain |

**Exit status:** 1 when the configuration cannot be used, when an output [cannot start](docs/storage.md#when-an-output-fails),
or when a device with `on_fail: fail_run` fails. A device that does not answer, a database that cannot be reached and rows
that fail to be written are only reported in the log, and the run exits with 0: monitor the arrival of data, not only the
status of the service.

## Documentation

| Document | Content |
|---|---|
| [Configuration](docs/configuration.md) | Every key of the YAML file, with its default |
| [Storage](docs/storage.md) | The three outputs, what each one writes and how values are represented |
| [Modbus behavior](docs/modbus.md) | Conformance to the specifications, retries, and settings for difficult devices |
| [Changelog](CHANGELOG.md) | Changes of each version |

## Maintainers

[@Atrabilis](https://github.com/Atrabilis)

## Contributing

Questions and bug reports go in the [issues](https://github.com/Atrabilis/modbus-agent/issues). Pull requests are
accepted; [CONTRIBUTING.md](CONTRIBUTING.md) explains how to build and test.

## License

[MIT](LICENSE) © Angel Andrade
