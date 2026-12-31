# Changelog

Releases follow [Semantic Versioning](https://semver.org/) since v1.0.1: `vMAJOR.MINOR.PATCH`, where MAJOR changes
break the configuration file or the output tables, MINOR adds features, and PATCH fixes bugs, dependencies or the build.
Older releases used `nightly-YYYYMMDD-<topic>` tags; they stay published but are not part of the SemVer sequence.

## Unreleased

### Added

- Keys that the agent does not know, such as a misspelled `succes_policy`, are reported with their line in the log and in `--check-config`. They are still ignored and do not change the exit status.
- `docs/configuration.md` lists the values each key accepts. A test fails when a key is not documented.

### Changed

- Docs: why `source` only accepts lowercase letters, digits and underscores.
- An unknown value in `on_fail` or `success_policy` of a healthcheck is reported, as `mode` already was, and `--check-config` ends with status 1. Before, the default was used without telling.

## v1.5.0 (2026-12-31)

### Changed

- Options are written in lowercase with dashes, as GNU programs do: `--config` (was `configPath`), `--env-file` (`envPath`), `--check-config` (`checkConfig`) and `--read-only` (`interrogateOnly`). The old names still work and print a notice.
- A register without `gain` now keeps the number the device sends (`gain: 1`). Before, it was multiplied by 0 and stored as 0 without any warning. Files that set `gain` are not affected; in the others, `map_hash` changes along with the values.
- `--read-only` no longer needs the dotenv file.
- README rewritten after the [Standard Readme](https://github.com/RichardLitt/standard-readme) specification. The reference moved to `docs/configuration.md`, `docs/storage.md` and `docs/modbus.md`, and building and testing to `CONTRIBUTING.md`.

### Fixed

- Docs: the README said that a run ends with status 1 when an output cannot start, without telling that a database that cannot be reached only logs a warning and ends with 0; that `timestamp_resolution` must not be *shorter* than the polling interval (it must not be longer); and that the counters include every request (function 2 is not counted). It did not say that unknown keys are ignored.

## v1.4.0 (2026-12-29)

### Changed

- `timeout_retries` also covers connections closed by the device. Before, the read was repeated only once, whatever the setting; that repetition stays, and each retry adds two more tries.
- Healthcheck probes follow the same rule: a closed connection is tried again up to `timeout_retries` times before it counts as a failed attempt of the probe, because it tells nothing about the slave.

## v1.3.0 (2026-12-29)

Review of the agent against the Modbus specifications. Existing configuration files keep working.

### Added

- A connection closed by the device is opened again and the read is repeated once, in both modes. Before, `rtu_over_tcp` lost every later read of the run.
- `rtu_over_tcp`: replies of another unit, function or size are discarded instead of ending the read, and what is left from an earlier request is dropped before the next one, so a late reply cannot be stored as the value of other registers.
- `timeout_retries` also works in `rtu_over_tcp`, and covers damaged frames and the exceptions 6 and 11.
- `-checkConfig` rejects addresses outside 0 to 65535, a `slave_id` above 255, more than 125 registers or 2000 coils in one read, an unknown `mode`, and a missing `ip`. A run skips the registers it cannot ask for; before, the numbers were cut and another register was read.
- `port` is optional and defaults to 502.

### Changed

- `timeout_retries` defaults to `1` instead of `0`. Retries stop after three blocks in a row without reply, so a device that is off adds little time to the run.
- Devices of one config with the same address are polled one after the other instead of over simultaneous connections.
- `apply-coil-state` checks that the reply repeats the request, and never sends a write twice.
- Modbus TCP and RTU share one client, and `github.com/goburrow/modbus` is no longer a dependency. The text of some errors changed.

## v1.2.0 (2026-12-29)

### Added

- `timeout_retries` per device: reads without reply are sent again. The default, `0`, keeps the previous behavior. Only for `mode: tcp`; `-check-config` rejects it with `rtu_over_tcp`.

### Changed

- Modbus TCP: a reply with another transaction id is discarded and the agent keeps waiting for its own until the timeout, as the Modbus Messaging on TCP/IP guide asks. Before, the first reply ended the read, and one of another client used up a retry. `transaction_id_retries` still applies when only foreign replies arrived.
- Transaction ids start at a random number in every run instead of 1, so that a reply of another client that also counts from 1 is not taken for an own one.
- The connection is opened again after an error that closes it or cuts a frame; before, every later read of the run failed.
- One log line per read that needed retries, instead of one per retry.

## v1.1.0 (2026-12-22)

### Added

- `postgres_readings` output, the default when `type` is omitted: one row per source, plant, device, subdevice, timestamp and series in a single table for every collector (`sql/readings.sql`), with `protocol`, `tags`, a JSONB `payload` (`fields` and `meta`), the bytes read (`raw`, format 1: one entry per Modbus block), `collector_version`, `map_hash` and `ingested_at`. The register maps are stored once per hash in a maps table. The table is checked when the output starts: missing required columns or key stop that output, missing optional columns are skipped with a warning. Rows are written in one batch, retried one by one when the batch fails.
- Top-level `source` in the polling config, required by `postgres_readings`.
- Rounding in `postgres_readings`: integer registers to the decimals of their `gain`, `F32BE` to the shortest decimal of the 32-bit value, or `decimals: n` per register. `postgres` and `postgres_shadow` are unchanged.
- `-version` flag, and the version printed at the start of every run. It comes from the build label (`-X main.version`, the release version or `git describe`) and the commit Go stores in the binary; a plain build reports `dev+<commit>`.
- `build.sh`: linux amd64/arm64 binaries with the `git describe` version and `SHA256SUMS`.
- CI: `security` workflow on every push and pull request with pinned scanners: gitleaks (new commits), Semgrep `p/default`, Trivy (dependencies, misconfigurations, licenses) and govulncheck. Any finding fails the check, except vulnerabilities without a fixed version (only reported) and permissive licenses (only restricted or forbidden ones fail).

### Changed

- Storage outputs are independent: one that cannot start (missing table, missing env, bad settings) is skipped and the others are written; the run then exits with status 1. Before, any output failing to start stopped the run before polling. The run still stops at start when no output can be started.
- An output without `type` is no longer rejected: it means `postgres_readings`.
- Release assets: one `SHA256SUMS` for both binaries (was one `.sha256` file per binary) and an SPDX SBOM (`sbom.spdx.json`). Binaries are built with the tag as their version, and the release fails if `-version` does not report it.
- Workflows reference actions by commit SHA instead of mutable tags, and run with read-only permissions unless they publish.
- `.gitignore`: `dist/`.

## v1.0.1 (2026-12-17)

First SemVer release. Same code as `nightly-20261217-security` (below); only the version scheme changes. v1.0.0 was
never published here: it is the baseline other repositories assigned to the nightly build that was running on the
sites in November 2026.

## nightly-20261217-security (2026-12-17)

### Security

- `github.com/jackc/pgx/v5` v5.9.1 → v5.9.2 (CVE-2026-41889 / GO-2026-5004: SQL injection with dollar-quoted strings in the simple protocol; that mode is not used here).
- `golang.org/x/text` v0.29.0 → v0.41.0 (CVE-2026-56851, CVE-2026-56852: denial of service on crafted input, reached through pgx's SCRAM password normalization).
- Release workflow: the manual tag input is passed through `env:` instead of being expanded inside the `run:` script (script injection).
- Build toolchain: `toolchain go1.27.5` in `go.mod`. Releases were built with the exact `go` line (Go 1.25, no longer supported) and carried its standard-library vulnerabilities (`net/http`, `crypto/tls`, `crypto/x509`, …). The `go` line stays at the minimum, 1.25.7.

### Added

- End-to-end test of the `postgres` output (one column per register) against a typed test table: values, NaN as a float, a register without a column skipped with a warning, tags in `flags`/`series_key`, the legacy `timescaledb` name, and the upsert of a second run.

### Fixed

- Docs: `sql/postgres_example.sql` and the README said tags such as `plant` could be separate columns and that `ip` became `ip_address`; the writer never did either. Tags other than the identity ones go into the `flags` JSONB column.

## nightly-20261027-postgres-rename (2026-10-27)

### Changed

- Storage outputs renamed to what they are: `timescaledb_shadow` -> `postgres_shadow` and `timescaledb` -> `postgres` (neither uses TimescaleDB features; both run on plain PostgreSQL). The old names are still accepted, as `type:` and as the settings block, with a `WARNING: ... renamed to ...` in the run log. Packages renamed to `storage/postgres_shadow` and `storage/postgres`.
- An unknown storage output type is rejected when the config is loaded, so `--checkConfig` reports it before deploy. `--checkConfig` now also checks the storage outputs (type, required settings, at least one enabled) and `timestamp_resolution`.

### Removed

- InfluxDB output (`influxdb2`) and the `influxdb-client-go` dependency. The last two production configs that used it pointed at a decommissioned server and had already been changed to drop it.

### Added

- `timestamp_resolution` (top level of the config, a Go duration, default `1m`): the step every sample timestamp is rounded down to. Before, one minute was hard-coded.
- `sql/postgres_shadow.sql` and `sql/postgres_example.sql`: table layouts for each output; the agent does not create tables.

- Tests for `pollDevice` against fake Modbus endpoints (`cmd/poll_test.go`): every datatype read in blocks with gains and slave offset, coils and input registers, an exception in one block, healthcheck with `skip_device` and `fail_run`, read timeout, unreachable endpoint, transaction id mismatch with and without retry, and RTU over TCP. Regular cases use the server from `github.com/simonvetter/modbus` (MIT, test-only dependency: it is not compiled into the agent binary); the transaction id and RTU cases use minimal servers written in the test.
- End-to-end test (`cmd/e2e_test.go`): builds the agent binary, runs it with a config and a dotenv file against the fake Modbus server and PostgreSQL, and checks the rows in a shadow table with the production layout, including a NaN register, an invalid register that must be skipped, and a second run that must upsert. Skipped unless `MODBUS_AGENT_E2E_PG` is set.
- CI: PostgreSQL 17.9 service for the end-to-end test and a merged coverage summary (unit tests plus the binary run) in the job summary.

## nightly-20261026-config-validatio (2026-10-26)

### Fixed

- Text registers (`STR`, `UTF8`): invalid UTF-8 is no longer passed through. Each invalid byte becomes U+FFFD, matching what `encoding/json` stores on the shadow path, so a direct `timescaledb` output no longer gets a string PostgreSQL rejects.
- Release build: the `release` workflow built only `cmd/main.go`, so any second file in `cmd/` broke the release; it now builds the `./cmd` package, and the `ci` workflow builds the binary the same way.
- `timescaledb_shadow`: a NaN or infinity in a float register no longer drops the whole row. JSON cannot encode those values, so `json.Marshal` failed and every field of that device and timestamp was lost; they are now sent as `"NaN"`, `"Infinity"` and `"-Infinity"`, which PostgreSQL stores as `double precision`.

### Added

- Register validation when the config is loaded (supported datatype, valid function code, enough words for the datatype, coil limits). An invalid register is skipped with a warning instead of being dropped on every read.
- `--checkConfig` flag: validate the config and exit with status 1 if any register is invalid, without the dotenv file or network access. On the production configs of 2026-10-26 it reports the three known typos (`U64` and `I16`).
- Tests for `decodeRegisterValue` and the datatype decoders (`cmd/decode_test.go`): whole 8- and 16-bit domains, 32- and 64-bit boundaries, fuzz targets, float special values, gains, short buffers and text types.
- `FuzzDecodeText`: the text decoder against an `encoding/json` round trip.
- Tests for the shadow payload (`storage/timescale_shadow/writer_test.go`).
- README: "How values are represented" and "Testing" sections.
- CI: new `ci` workflow runs `go vet ./...` and `go test ./...` on every push and pull request; the `release` workflow now runs the tests before building binaries.
- CI: GitHub Actions updated to their current majors, all on Node 24 (`checkout` v7, `setup-go` v7, `upload-artifact` v7, `download-artifact` v8, `action-gh-release` v3). `download-artifact` v8 now fails on a hash mismatch instead of warning.
