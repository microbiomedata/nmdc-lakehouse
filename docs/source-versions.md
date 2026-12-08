# Choose the nmdc-schema source release

Every export, validation and publication command reads records under one
nmdc-schema release, the source release. This page says how to find the
supported releases, which one production runs, and how to add a new one. It
names no release numbers on purpose, because the commands below read them from
the repository and from the NMDC runtime API.

## Supported releases

Each supported release has one optional extra in `pyproject.toml`, named
`source-<major>-<minor>`, that pins `nmdc-schema` exactly. Those extras are the
only list. `scripts/uv_with_source.sh`, the doctor and
`scripts/python/setup_pod_runtime.py` all read them through
`src/nmdc_lakehouse/source_versions.py`. To print them, newest first, with the
default marked:

<!-- verified: 2026-11-23 printed the four supported releases with the newest marked as the default. -->
```bash
just source-versions
```

The default is the newest final release. A release candidate can have an extra
but never becomes the default. Set `NMDC_SCHEMA_VERSION` to choose another
release. An unsupported value stops the command and lists the supported ones.
nmdc-schema publishes some releases with two parts, such as `11.25`, and
`11.25` and `11.25.0` select the same extra.

Each source release has a matching flat schema in the pinned
`nmdc-lakehouse-schema` package. The flat target version is
`<source release>+flat.<FLATTENER_VERSION>`. The
[schema repository's source-version guide](https://microbiomedata.github.io/nmdc-lakehouse-schema/source-versions/)
lists the packaged artifacts and their table counts.

## The release production runs

The NMDC runtime API reports the nmdc-schema release production runs, at
https://api.microbiomedata.org/version. This prints it:

<!-- verified: 2026-11-23 printed 11.26.0. -->
```bash
just production-source-version
```

The API version does not certify that every MongoDB record has been migrated.
`just source-preflight` reads MongoDB's migration metadata and refuses a source
release the data has not been migrated to. A completed migration version can
lag the deployed schema across releases that need no data migration, as
described in the
[11.24.0 rollout record](source-schema-1124-rollout.md#completed-migration-versions-can-lag-the-deployed-schema).

## Export with the production release

With the read-only tunnel open (see
[the production dump guide](mongodb-connection.md#complete-production-dump-in-two-terminals)):

<!-- unverified: no export has been run with the version read from the API, and no tracking issue is named here. -->
```bash
export NMDC_SCHEMA_VERSION="$(just production-source-version)"
just install-all
just source-preflight
just etl-collections
```

Set the version once for every export, manifest, cleanup and validation command
in a run. Selecting a flat artifact that does not match the installed source
package is refused.

## Add a new nmdc-schema release

Dependabot does not open version updates for nmdc-schema (see
`.github/dependabot.yml`), because each release needs a matching flat schema
first. New releases are listed at https://pypi.org/project/nmdc-schema/.

1. Release `nmdc-lakehouse-schema` with a flat schema for the new source release.
2. Pin that `nmdc-lakehouse-schema` release in `pyproject.toml`.
3. Add the `source-<major>-<minor>` extra and its entry in `[tool.uv] conflicts`,
   and raise the `nmdc-schema` limit in `[project] dependencies`.
4. Run `just lock`, then `just check`.

Nothing else lists releases. CI tests the default release in `check` and every
other supported release in the `older-sources` job, which reads
`just source-versions --older`.
