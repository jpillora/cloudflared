#!/usr/bin/env bash
set -euo pipefail

repo=$(git rev-parse --show-toplevel)
cd "$repo"
export GOWORK=off
module=$(go list -m -f '{{.Path}}')
scratch=$(mktemp -d)
trap 'rm -r -- "$scratch"' EXIT

# Mirror the dependency versions and replaces a host needs, then build the
# example as the main package of an independent module.
cp go.mod go.sum embed/examples/fileserver/main.go "$scratch/"
cd "$scratch"
go mod edit -module=example.com/cloudflared-embed-consumer \
  -require="$module@v0.0.0" -replace="$module=$repo"
go build -mod=readonly -o "$scratch/fileserver" .
