# Contributing

Questions and bug reports go in the [issues](https://github.com/Atrabilis/modbus-agent/issues). For a bug, include the
output of `modbus-agent --version`, the configuration without addresses or names that should stay private, and the log of
a run with `--read-only`.

Pull requests are accepted. Before opening one:

- run the [tests](#testing); a change of behavior comes with a test;
- update the [documentation](README.md#documentation) if the change alters how the agent is configured, used or built;
- describe it in [CHANGELOG.md](CHANGELOG.md).

## Building

With the Go version of [`go.mod`](go.mod) or later:

```bash
go build -o modbus-agent ./cmd
```

To build both Linux binaries with `SHA256SUMS`:

```bash
./build.sh            # into dist/
```

## Version

Each run prints `modbus-agent <version>` first, and `postgres_readings` writes the same text to `collector_version`. Nobody edits it by hand:

- `-X main.version=<label>` at build time gives the label: the release workflow passes the release tag (`v1.1.0`) and [`build.sh`](build.sh) passes `git describe --tags --long --dirty --match 'v*'` (`v1.0.1-3-g2a7370e`, 3 commits after `v1.0.1`);
- Go stores the commit and whether the tree had uncommitted changes in the binary; a label without the commit gets it appended (`v1.1.0+2367631436ef`), changes add `.dirty` or keep git's `-dirty`;
- a plain `go build` gives `dev+<commit>`.

`modbus-agent --version` also prints the full commit, its date and the Go version. Deployments should refuse a `dev` or dirty binary.

Releases follow [Semantic Versioning](https://semver.org/): pushing a tag `vX.Y.Z` runs the
[release workflow](.github/workflows/release.yml), which tests, builds and publishes the binaries.

## Helper tools

Two small programs in `cmd/` are not part of the releases:

- `go run ./cmd/read-coil-range --ip 192.0.2.10 --start-register 0 --quantity 16` reads and prints coils.
- `go run ./cmd/apply-coil-state --config desired-state.yml --dry-run` shows the coils it would set. **Without `--dry-run` it
  writes to the device.**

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
