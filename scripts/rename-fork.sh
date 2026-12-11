#!/usr/bin/env bash
#
# rename-fork.sh — rewrite the module namespace from the upstream cloudflare
# path to this fork's jpillora path, so the fork can be imported directly as
# github.com/jpillora/cloudflared/... (see FORK.md).
#
# The embed-patches branch uses upstream import paths. Run this from a
# detached checkout of that branch to generate embed. Running it twice is a
# no-op.
#
# It rewrites Go import paths, `-X` ldflag symbol paths, tooling prefixes
# (goimports -local, go vet, IMPORT_PATH) and capnp $Go.import annotations.
# It deliberately LEAVES http(s):// URLs (docs, OCI image labels) pointing at
# the upstream project — those are protected by the //-lookbehind below.
#
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

OLD='github.com/cloudflare/cloudflared'
NEW='github.com/jpillora/cloudflared'

command -v perl >/dev/null || { echo "rename-fork.sh: perl is required" >&2; exit 1; }

# Files to transform: tracked Go sources (excluding vendored deps) plus the
# specific build/config files that embed the import path. Docs (*.md) and
# vendor/ are intentionally excluded.
scanned=0
changed=0
while IFS= read -r -d '' f; do
  [ -f "$f" ] || continue
  scanned=$((scanned + 1))
  before=$(git hash-object "$f")
  # Rewrite OLD -> NEW unless immediately preceded by "//" (i.e. part of a URL).
  perl -i -pe '
    if (s{(?<!//)\Qgithub.com/cloudflare/cloudflared\E(?![\w.-])}{github.com/jpillora/cloudflared}g && $ARGV =~ /\.sh\z/) {
      s/[ \t]+$//;
    }
  ' -- "$f"
  after=$(git hash-object "$f")
  [ "$before" != "$after" ] && changed=$((changed + 1)) || true
done < <(git ls-files -z -- '*.go' 'go.mod' 'Makefile' 'Dockerfile*' '*.capnp' '.ci/*.sh' ':(exclude)vendor/**')

echo "rename-fork.sh: $OLD -> $NEW"
echo "  scanned ${scanned} files, modified ${changed}."
