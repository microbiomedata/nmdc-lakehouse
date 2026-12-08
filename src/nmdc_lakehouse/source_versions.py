"""Read the supported nmdc-schema source releases from pyproject.toml.

Each supported release has one optional extra, ``source-<major>-<minor>``, that pins
``nmdc-schema`` exactly. Those extras are the only list of supported releases:
``scripts/uv_with_source.sh``, ``scripts/python/setup_pod_runtime.py`` and the doctor
read them instead of keeping their own copies. Adding a release means adding its
extra (and its ``[tool.uv] conflicts`` entry) and updating ``uv.lock``.

Versions are compared as PEP 440 releases, not strings: nmdc-schema 11.25 was published
as ``11.25``, and ``11.25`` and ``11.25.0`` name the same release.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

SOURCE_EXTRA = re.compile(r"source-(\d+)-(\d+)")
SOURCE_PIN = re.compile(r"nmdc-schema==((\d+)\.(\d+)(?:\.\d+)?(?:rc\d+)?)")


def source_extras(pyproject: Path) -> dict[str, str]:
    """Map each supported nmdc-schema version to the extra that installs it.

    Raises ``ValueError`` when a ``source-*`` extra does not hold exactly one pin
    whose major and minor match its name.
    """
    extras = tomllib.loads(pyproject.read_text(encoding="utf-8"))["project"]["optional-dependencies"]
    supported: dict[str, str] = {}
    for name, requirements in extras.items():
        extra = SOURCE_EXTRA.fullmatch(name)
        if not extra:
            continue
        pin = SOURCE_PIN.fullmatch(requirements[0]) if len(requirements) == 1 else None
        if pin is None or pin.group(2, 3) != extra.group(1, 2):
            raise ValueError(f"Extra {name} must pin exactly one matching nmdc-schema release.")
        supported[pin.group(1)] = name
    if not supported:
        raise ValueError("pyproject.toml declares no source-* extras.")
    return supported


def default_source_version(supported: dict[str, str]) -> str:
    """Return the newest supported final release; release candidates are never the default."""
    finals = [version for version in supported if "rc" not in version]
    if not finals:
        raise ValueError("pyproject.toml declares no final source release.")
    return max(finals, key=lambda version: tuple(int(part) for part in version.split(".")))


RELEASE = re.compile(r"(0|[1-9]\d*)\.(0|[1-9]\d*)(?:\.(0|[1-9]\d*))?(?:rc(0|[1-9]\d*))?")


def _release(version: str) -> tuple[int, int, int, int | None] | None:
    """Return ``(major, minor, patch, rc)`` for a version in normal form, else ``None``."""
    match = RELEASE.fullmatch(version)
    if match is None:
        return None
    major, minor, patch, rc = match.groups()
    return int(major), int(minor), int(patch or 0), None if rc is None else int(rc)


def same_release(left: str, right: str) -> bool:
    """Return whether two nmdc-schema versions name the same PEP 440 release.

    Only ``X.Y`` or ``X.Y.Z`` with an optional ``rcN``, already in normal form, compare
    equal: ``11.25`` and ``11.25.0`` match, but ``v11.25.0`` or ``11.25.0 `` (from
    MongoDB, say) do not. This uses only the standard library, so
    scripts/python/setup_pod_runtime.py and scripts/uv_with_source.sh can use it before
    any project environment exists.
    """
    release = _release(left)
    return release is not None and release == _release(right)


def supported_release(selected: str, supported: dict[str, str]) -> str | None:
    """Return the pinned version in ``supported`` that names the same release as ``selected``."""
    return next((pinned for pinned in supported if same_release(pinned, selected)), None)


_DEFAULT = object()


def main(argv: list[str] | None = None) -> int:
    """Print the supported nmdc-schema releases, one per line, newest first.

    Each line is ``<version> <extra>``, and the default release is marked ``(default)``.
    ``--older`` prints only the non-default versions, for CI loops. ``--extra [VERSION]``
    prints the extra that installs VERSION, or the default release when VERSION is
    omitted, and exits 2 when VERSION is not supported. The module needs only the
    standard library, so ``uv run --no-project python src/nmdc_lakehouse/source_versions.py`` works before
    any project environment exists.
    """
    import argparse
    import sys

    parser = argparse.ArgumentParser(description="Print the supported nmdc-schema releases, newest first.")
    parser.add_argument("--older", action="store_true", help="Print only the non-default versions.")
    parser.add_argument(
        "--extra", nargs="?", const=_DEFAULT, metavar="VERSION", help="Print the extra that installs VERSION."
    )
    args = parser.parse_args(argv)
    supported = source_extras(Path(__file__).resolve().parents[2] / "pyproject.toml")
    default = default_source_version(supported)

    def key(version: str) -> tuple[int, ...]:
        return tuple(int(part) for part in re.findall(r"\d+", version))

    newest_first = sorted(supported, key=key, reverse=True)
    if args.extra is not None:
        pinned = default if args.extra is _DEFAULT else supported_release(args.extra, supported)
        if pinned is None:
            print(f"Unsupported NMDC_SCHEMA_VERSION; use one of: {' '.join(newest_first)}", file=sys.stderr)
            return 2
        print(supported[pinned])
        return 0
    for version in newest_first:
        if args.older:
            if version != default:
                print(version)
        else:
            print(f"{version} {supported[version]}{' (default)' if version == default else ''}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
