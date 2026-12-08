# Package versions and releases

`nmdc-lakehouse` is installable but remains in active development. The existing
`v0.1.0` repository tag predates this release policy. Version `0.2.0.dev0` is
the next pre-release foundation, not a claim of a stable public API or a
published PyPI release.

## Version source

`[project].version` in `pyproject.toml` is the single version source. Hatchling
writes that value into distribution metadata, and both
`nmdc_lakehouse.__version__` and `nmdc-lakehouse --version` read the installed
metadata. The wheel, source distribution, import, and CLI must agree.

Versions follow PEP 440 and use semantic-versioning-compatible release numbers:

- increment the major version for incompatible supported-interface changes;
- increment the minor version for compatible features;
- increment the patch version for compatible fixes; and
- use `.devN`, `aN`, `bN`, or `rcN` suffixes for development and pre-release
  builds.

## Validate a release candidate

Use the locked Python 3.13 environment:

<!-- unverified: no run of this procedure is recorded, and no tracking issue is
     named here. -->
```bash
just check
just test-dist
```

`just test-dist` builds one wheel and one source distribution in a temporary
directory. It then creates an isolated Python 3.13 environment containing the
built wheel, not the source checkout, and verifies package metadata, the public
version import, the CLI version, and inclusion of the MIT license in both
archives. Temporary build products are removed automatically. The ordinary
`just build` recipe writes archives to `dist/` when a maintainer wants to
inspect or retain them.

## Prepare a release

1. Choose the PEP 440 version and update `[project].version` in
   `pyproject.toml` in a pull request.
2. Summarize user-visible changes in the pull request and resulting GitHub
   release notes. This repository does not yet maintain a separate changelog.
3. Run `just check` and `just test-dist`, and require the corresponding CI
   checks on the final commit.
4. Merge through the normal human-maintainer process.
5. From the merged `main` commit, create an annotated `v<version>` tag and a
   matching GitHub release.

There is no automated PyPI publication workflow yet. If public publication is
enabled, use PyPI Trusted Publishing from a protected GitHub environment. Do
not create or store a long-lived PyPI API token in repository secrets.

## The flat schema and its versioning live in nmdc-lakehouse-schema

The flattened target schema is a product of the `nmdc-lakehouse-schema` package, not this
repository. Its own version (`<nmdc-schema version>+flat.<flattener version>`, for example
`11.24.0+flat.1.3.0`), the `FLATTENER_VERSION` bump discipline, the `flat_schema_sha256` digest,
and the drift check all live in that repository; follow its release docs when the flat schema moves.

This repository consumes the shipped artifact matching the selected source package.
Supported exact source extras and the schema package move in a coordinated update. At validation time
`assert_source_schema_aligned()` fails fast if the installed `nmdc-schema` differs from the source
version the artifact was built from.

`just source-versions` lists the supported source selections and marks the
default. All of them come from the published `nmdc-lakehouse-schema` release
pinned in `pyproject.toml`. The lock file records its PyPI wheel and source
archive, so no Git candidate or direct-reference metadata exception is needed.
[Choose the source release](source-versions.md) says how to add a release.
The [rollout guide](source-schema-1124-rollout.md) records output changes,
consumer integration checks, and production-data blockers. A successful package
installation does not establish that the source data is ready for export.

### Artifacts declare the schema that produced them

A Parquet footer carries `nmdc_lakehouse.target_schema_version`, and the snapshot manifest
records it per artifact plus a `target_schema_versions` summary. So a **file** can name the
projection that wrote it without reference to this repository.

A **lakehouse table** carries the same fact in its properties, under the same names:

| property | what it says |
| --- | --- |
| `nmdc_lakehouse.target_schema_version` | which flat schema produced this table |
| `nmdc_lakehouse.snapshot_id` | which snapshot the rows came from |

`stage-publication` sets them in one `ALTER` per table, alongside the descriptions, and reads
them back whether or not it wrote them. A plan that cannot name a version labels nothing rather
than guessing, because a consumer cannot tell a guess from a fact.

They are set on the **staging** namespace, which is where the metadata step runs. They reach
`nmdc.metadata` through the implemented combined promotion path in
[the promotion guide](berdl-upload.md#plan-separately-authorized-canonical-promotion).
Each promotion requires approval of the exact plan. The September candidate was
promoted on 2026-09-28 and the promotion's read-back checked the planned
descriptions and properties; see [the 2026-09-28 promotion record](runs/2026-09-28-production-promotion.md).

More than one entry in `target_schema_versions` means a snapshot was assembled across a flattener
change and is not internally consistent. Nothing could previously detect that.

Two format versions moved together and both readers accept the old value:

| Field | Was | Is |
| --- | --- | --- |
| `footer_metadata_format_version` | `1` | `2` |
| `manifest_format_version` | `1` | `2` |

**Snapshot identity is computed over the field set the manifest itself declares.** That is not a
nicety. The identity is a hash of the manifest document, so adding a field silently invalidates
every snapshot ever written: adding this one turned `validate-snapshot` on the 2026-08-21
snapshot, which the verified staging run was built from, into "Snapshot identity does not match
the manifest content". A version 1 manifest is hashed without the version 2 fields and keeps the
identity it was written with.

Anything added to the manifest in future needs the same treatment, in three places, because one
added field broke existing snapshots three separate ways:

1. Add the field name to `_TOP_LEVEL_FIELDS_ADDED_AT_VERSION_2` or
   `_ARTIFACT_FIELDS_ADDED_AT_VERSION_2` in `src/nmdc_lakehouse/snapshot_manifest.py`, whichever
   level it sits at. They are separate lists because `footer_metadata_format_version` is new on
   an artifact and original at the top level, and one shared list stripped both.
2. Bump `MANIFEST_FORMAT_VERSION` and widen `SUPPORTED_MANIFEST_FORMAT_VERSIONS` rather than
   pinning the reader to the new value.
3. Check `validate_snapshot`, which compares freshly read artifacts against stored ones. A new
   per-artifact field makes an untouched file look changed until the rebuilt records are
   normalised to the manifest's declared version.

Then run `validate-snapshot` against a snapshot written before the change. That is what caught
all three; none of them failed a unit test first.

### Produce the diff report for a release

The flat schema is diffed in the `nmdc-lakehouse-schema` repository, which owns the schema-diff
tooling. Produce the report there and include it in the release notes when the flat schema moved.

## Supported Python

The package supports Python 3.13 and intentionally excludes Python 3.14. Keep
`.python-version`, `requires-python`, uv configuration, CI, documentation, and
wheel validation aligned when that policy changes.
