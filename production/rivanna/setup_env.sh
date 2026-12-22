#!/usr/bin/env bash
# Build the Python environment of the nightly statistics job on Rivanna.
#
# There is one environment per bedboss commit, ~/envs/bedboss-fill-stats/<commit>,
# and `current` links to the one in use. nightly.sh runs this first; if the build
# fails, `current` still points to the last version that worked.
#
# Usage: bash production/rivanna/setup_env.sh
set -euo pipefail

GTARS_VERSION=0.12.1 # the version that calculated the backlog
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ENVS="$HOME/envs/bedboss-fill-stats"
UV="$HOME/.local/bin/uv"
COMMIT="$(git -C "$REPO" rev-parse HEAD)"

unset PYTHONPATH # Rivanna sets it, and it would leak into the environment

works() {
  "$1/bin/bedboss" fill-stats nightly --help >/dev/null &&
    "$1/bin/python" -c "import bbconf, bedboss.bedstat.gtars_stats"
}

mkdir -p "$ENVS"
previous="$(readlink "$ENVS/current" || true)"
if [[ "$previous" == "$COMMIT" ]]; then
  echo "Environment for $COMMIT is already in use"
  exit 0
fi

if [[ ! -d "$ENVS/$COMMIT" ]]; then
  # Built under another name and moved when it works, so a folder named after a
  # commit is always complete.
  build="$ENVS/building"
  rm -rf "$build"
  # uv's own Python: Rivanna's modules get removed
  "$UV" venv --managed-python --python 3.12 --relocatable "$build"
  # Leaves out bbconf[local], the large machine learning packages
  echo "bbconf>=0.17.0" >"$build/overrides.txt"
  # A git URL, not the folder, so that uncommitted edits never get in
  "$UV" pip install --python "$build/bin/python" --overrides "$build/overrides.txt" \
    "bedboss @ git+file://$REPO@$COMMIT" "gtars==$GTARS_VERSION"
  works "$build"
  mv "$build" "$ENVS/$COMMIT"
else
  works "$ENVS/$COMMIT"
fi

ln -sfn "$COMMIT" "$ENVS/current.new"
mv -T "$ENVS/current.new" "$ENVS/current"
echo "Now using the environment for $COMMIT"

# Keep the previous environment, delete older ones
find "$ENVS" -mindepth 1 -maxdepth 1 -type d \
  ! -name "$COMMIT" ! -name "${previous:-$COMMIT}" -exec rm -rf {} +
