#!/usr/bin/env bash
# Builds the image from the current commit: docker/build.sh
# ALLOW_DIRTY=1 permits uncommitted changes and marks the revision as dirty.
# STAGE=0 skips `sbt stage` and uses the JARs that are already in target/stage/lib.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

revision="$(git rev-parse --short=12 HEAD)"
if [ -n "$(git status --porcelain)" ]; then
  [ "${ALLOW_DIRTY:-0}" = 1 ] || {
    echo "The tree has uncommitted changes. Commit them, or set ALLOW_DIRTY=1." >&2; exit 1; }
  revision="$revision-dirty"
fi
[ "${STAGE:-1}" = 0 ] || sbt stage

docker build -f docker/Dockerfile --build-arg "REVISION=$revision" \
  -t "ghcr.io/ravindu56/mdspark-driver:$revision" \
  -t "ghcr.io/ravindu56/mdspark-coordinator:$revision" .
echo "$revision"
