#!/usr/bin/env bash
# Keep source selection out of Just's global evaluation so diagnostics remain usable.
# The supported releases are the source-<major>-<minor> extras in pyproject.toml.
# src/nmdc_lakehouse/source_versions.py reads them with tomllib and picks the extra. It runs on the
# uv-managed Python from .python-version, without the project environment, so no host Python is needed.
set -euo pipefail

versions="$(dirname "$0")/../src/nmdc_lakehouse/source_versions.py"
# An unset NMDC_SCHEMA_VERSION selects the default release. A set one, even empty, must be supported.
if [ -z "${NMDC_SCHEMA_VERSION+set}" ]; then
  source_extra=$(uv run --no-project --quiet python "$versions" --extra)
else
  source_extra=$(uv run --no-project --quiet python "$versions" --extra="$NMDC_SCHEMA_VERSION")
fi

case "${1-}" in
  run|sync) uv_command=$1; shift ;;
  *) echo "Usage: uv_with_source.sh {run|sync} [arguments...]" >&2; exit 2 ;;
esac

exec uv "$uv_command" --extra "$source_extra" "$@"
