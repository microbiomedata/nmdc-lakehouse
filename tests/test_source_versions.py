"""The source-* extras in pyproject.toml are the one list of supported nmdc-schema releases."""

from pathlib import Path

import pytest

from nmdc_lakehouse.source_versions import default_source_version, same_release, source_extras, supported_release

ROOT = Path(__file__).resolve().parents[1]


def _pyproject(tmp_path: Path, extras: str) -> Path:
    path = tmp_path / "pyproject.toml"
    path.write_text(f"[project]\nname = 'x'\n\n[project.optional-dependencies]\ndev = ['pytest']\n{extras}")
    return path


def test_checked_in_extras_pin_one_release_each():
    supported = source_extras(ROOT / "pyproject.toml")
    assert supported
    for version, extra in supported.items():
        major, minor = version.split(".")[:2]
        assert extra == f"source-{major}-{minor}"


def test_release_candidate_is_supported_but_never_the_default(tmp_path):
    supported = source_extras(
        _pyproject(
            tmp_path,
            "source-11-24 = ['nmdc-schema==11.24.0']\n"
            "source-11-25 = ['nmdc-schema==11.25.0rc2']\n"
            "source-11-3 = ['nmdc-schema==11.3.0']\n",
        )
    )
    assert supported == {"11.24.0": "source-11-24", "11.25.0rc2": "source-11-25", "11.3.0": "source-11-3"}
    assert default_source_version(supported) == "11.24.0"


@pytest.mark.parametrize(
    "extras",
    [
        "source-11-24 = ['nmdc-schema==11.23.0']\n",
        "source-11-24 = ['nmdc-schema>=11.24.0']\n",
        "source-11-24 = ['nmdc-schema==11.24.0', 'pymongo']\n",
        "",
    ],
)
def test_malformed_source_extras_are_rejected(tmp_path, extras):
    with pytest.raises(ValueError):
        source_extras(_pyproject(tmp_path, extras))


def test_only_release_candidates_leave_no_default():
    with pytest.raises(ValueError, match="no final source release"):
        default_source_version({"11.25.0rc2": "source-11-25"})


@pytest.mark.parametrize(
    ("left", "right", "same"),
    [
        ("11.25", "11.25.0", True),
        ("11.25.0rc2", "11.25rc2", True),
        ("11.25", "11.25.1", False),
        ("11.25rc2", "11.25", False),
        ("11.25", "not-a-version", False),
        ("v11.25.0", "11.25.0", False),
        ("11.25.0 ", "11.25.0", False),
        ("11.25.0-rc1", "11.25.0rc1", False),
    ],
)
def test_versions_compare_as_pep440_releases(left, right, same):
    assert same_release(left, right) is same


def test_two_part_final_release_is_supported_and_the_default(tmp_path):
    supported = source_extras(
        _pyproject(tmp_path, "source-11-24 = ['nmdc-schema==11.24.0']\nsource-11-25 = ['nmdc-schema==11.25']\n")
    )
    assert supported == {"11.24.0": "source-11-24", "11.25": "source-11-25"}
    assert default_source_version(supported) == "11.25"
    assert supported_release("11.25.0", supported) == "11.25"
    assert supported_release("11.24", supported) == "11.24.0"
    assert supported_release("11.26.0", supported) is None


def test_listing_marks_the_default_and_older_lists_the_rest(capsys):
    from nmdc_lakehouse.source_versions import main

    supported = source_extras(ROOT / "pyproject.toml")
    default = default_source_version(supported)
    assert main([]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert sorted(line.split()[0] for line in lines) == sorted(supported)
    assert [line for line in lines if line.endswith("(default)")] == [f"{default} {supported[default]} (default)"]
    assert main(["--older"]) == 0
    assert sorted(capsys.readouterr().out.split()) == sorted(v for v in supported if v != default)


def test_extra_lookup_names_the_extra_or_refuses(capsys):
    from nmdc_lakehouse.source_versions import main

    supported = source_extras(ROOT / "pyproject.toml")
    default = default_source_version(supported)
    assert main(["--extra"]) == 0
    assert capsys.readouterr().out == f"{supported[default]}\n"
    two_part = ".".join(default.split(".")[:2])
    assert main(["--extra", two_part]) == 0
    assert capsys.readouterr().out == f"{supported[default]}\n"
    assert main(["--extra", "0.0.1"]) == 2
    assert "Unsupported NMDC_SCHEMA_VERSION" in capsys.readouterr().err
    assert main(["--extra", ""]) == 2
