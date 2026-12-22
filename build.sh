#!/usr/bin/env bash
# Build the agent for linux amd64 and arm64 with its version stamped in.
#
# The version comes from git, never from a hand-edited file:
#   git describe --tags --long --dirty --match 'v*'
#   -> v1.0.1-3-g2a7370e        3 commits after the last tag, at 2a7370e
#   -> v1.0.1-3-g2a7370e-dirty  same, with uncommitted changes
# The binary prints it with -version and writes it to collector_version.
# Deployments refuse dirty builds, so commit before building for a host.
#
# Usage: ./build.sh [output dir]   (default: dist/)
set -euo pipefail

cd "$(dirname "$0")"
out="${1:-dist}"

# Tags are v*; the prefixed form modbus-agent/v*, used where several
# components share one repository, is tried first.
if ! version=$(git describe --tags --long --dirty --match 'modbus-agent/v*' 2>/dev/null) &&
  ! version=$(git describe --tags --long --dirty --match 'v*' 2>/dev/null); then
  echo "build.sh: git describe found no v* tag; run 'git fetch --tags' first" >&2
  exit 1
fi
version="${version#modbus-agent/}"
case "$version" in
  *-dirty) echo "build.sh: WARNING: uncommitted changes, version $version (not deployable)" >&2 ;;
esac

mkdir -p "$out"
rm -f "$out"/modbus-agent-linux-* "$out"/SHA256SUMS
for arch in amd64 arm64; do
  CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath \
    -ldflags="-s -w -X main.version=$version" \
    -o "$out/modbus-agent-linux-$arch" ./cmd
done
(cd "$out" && sha256sum modbus-agent-linux-* > SHA256SUMS)

echo "modbus-agent $version"
cat "$out/SHA256SUMS"
