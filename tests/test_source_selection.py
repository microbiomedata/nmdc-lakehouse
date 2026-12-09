"""Exercise the real Just entry points without installing packages or contacting services."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from nmdc_lakehouse.source_versions import default_source_version, source_extras

ROOT = Path(__file__).resolve().parents[1]

_SUPPORTED = source_extras(ROOT / "pyproject.toml")
DEFAULT_EXTRA = _SUPPORTED[default_source_version(_SUPPORTED)]


@pytest.fixture
def recipes(tmp_path):
    shutil.copyfile(ROOT / "justfile", tmp_path / "justfile")
    shutil.copyfile(ROOT / "pyproject.toml", tmp_path / "pyproject.toml")
    (tmp_path / "scripts").mkdir()
    shutil.copyfile(ROOT / "scripts/uv_with_source.sh", tmp_path / "scripts/uv_with_source.sh")
    (tmp_path / "src/nmdc_lakehouse").mkdir(parents=True)
    shutil.copyfile(ROOT / "src/nmdc_lakehouse/source_versions.py", tmp_path / "src/nmdc_lakehouse/source_versions.py")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    uv = bin_dir / "uv"
    # The wrapper asks source_versions.py for the extra through `uv run --no-project ... python`.
    # Run that call for real with this interpreter, and record every other uv call.
    uv.write_text(
        "#!/bin/sh\n"
        'if [ "$1 $2 $3 $4" = "run --no-project --quiet python" ]; then shift 4; '
        f'exec "{sys.executable}" "$@"; fi\n'
        'printf "%s\\n" "$@" > "$UV_ARGUMENTS"\n'
    )
    uv.chmod(0o755)
    arguments = tmp_path / "uv-arguments.txt"
    env = {**os.environ, "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}", "UV_ARGUMENTS": str(arguments)}
    env.pop("NMDC_SCHEMA_VERSION", None)

    def run(*args, selection=None, dotenv=None):
        if selection is not None:
            env["NMDC_SCHEMA_VERSION"] = selection
        if dotenv is not None:
            (tmp_path / ".env").write_text(f"NMDC_SCHEMA_VERSION={dotenv}\n")
        result = subprocess.run(["just", *args], cwd=tmp_path, env=env, capture_output=True, text=True, check=False)
        argv = arguments.read_text().splitlines() if arguments.exists() else []
        return result, argv

    return run


@pytest.mark.parametrize("recipe", ["build", "lock", "test-dist"])
def test_package_only_recipes_render_with_unsupported_source(recipes, recipe):
    result, argv = recipes("--dry-run", recipe, selection="unsupported")
    assert result.returncode == 0, result.stderr
    assert not argv


def test_doctor_reaches_installed_diagnostic_without_selecting_or_syncing_source(recipes):
    result, argv = recipes("doctor", selection="unsupported")
    assert result.returncode == 0, result.stderr
    assert argv == ["run", "--no-sync", "nmdc-lakehouse", "doctor"]


@pytest.mark.parametrize("recipe", ["source-preflight", "install-all"])
@pytest.mark.parametrize("selection", ["unsupported", "", "--older", "--extra"])
def test_source_aware_commands_reject_unsupported_selection_before_uv(recipes, recipe, selection):
    result, argv = recipes(recipe, selection=selection)
    assert result.returncode != 0
    assert "Unsupported NMDC_SCHEMA_VERSION" in result.stderr
    assert not argv


@pytest.mark.parametrize(
    ("selection", "dotenv", "extra"),
    [(None, None, DEFAULT_EXTRA), (None, "11.23.0", "source-11-23"), ("11.24.0", "11.23.0", "source-11-24")],
)
def test_runtime_selection_preserves_default_dotenv_and_shell_precedence(recipes, selection, dotenv, extra):
    result, argv = recipes("cli", "--help", selection=selection, dotenv=dotenv)
    assert result.returncode == 0, result.stderr
    assert argv == ["run", "--extra", extra, "nmdc-lakehouse", "--help"]


def test_install_keeps_locked_dev_docs_and_production_source(recipes):
    result, argv = recipes("install-all", selection="11.23.0")
    assert result.returncode == 0, result.stderr
    assert argv == ["sync", "--extra", "source-11-23", "--locked", "--extra", "dev", "--extra", "docs"]


def _add_release_candidate_extra(tmp_path):
    pyproject = tmp_path / "pyproject.toml"
    extras = "[project.optional-dependencies]\n"
    candidate = 'source-11-99 = ["nmdc-schema==11.99.0rc2"]\n'
    pyproject.write_text(pyproject.read_text().replace(extras, extras + candidate, 1))


@pytest.mark.parametrize("selection", ["11.99.0rc2", "11.99rc2"])
def test_wrapper_selects_a_release_candidate_extra(recipes, tmp_path, selection):
    _add_release_candidate_extra(tmp_path)
    result, argv = recipes("cli", "--help", selection=selection)
    assert result.returncode == 0, result.stderr
    assert argv == ["run", "--extra", "source-11-99", "nmdc-lakehouse", "--help"]


def test_wrapper_default_ignores_a_release_candidate_extra(recipes, tmp_path):
    _add_release_candidate_extra(tmp_path)
    result, argv = recipes("cli", "--help")
    assert result.returncode == 0, result.stderr
    assert argv[:3] == ["run", "--extra", DEFAULT_EXTRA]


@pytest.mark.parametrize(("pin", "selection"), [("11.99", "11.99.0"), ("11.99.0", "11.99")])
def test_wrapper_treats_two_and_three_part_releases_as_one(recipes, tmp_path, pin, selection):
    pyproject = tmp_path / "pyproject.toml"
    extras = "[project.optional-dependencies]\n"
    pyproject.write_text(pyproject.read_text().replace(extras, f'{extras}source-11-99 = ["nmdc-schema=={pin}"]\n', 1))
    result, argv = recipes("cli", "--help", selection=selection)
    assert result.returncode == 0, result.stderr
    assert argv == ["run", "--extra", "source-11-99", "nmdc-lakehouse", "--help"]


def test_wrapper_reads_extras_written_in_any_valid_toml_form(recipes, tmp_path):
    pyproject = tmp_path / "pyproject.toml"
    extras = "[project.optional-dependencies]\n"
    newest = "source-11-99 = [  # the newest release\n    'nmdc-schema==11.99.0',\n]\n"
    pyproject.write_text(pyproject.read_text().replace(extras, extras + newest, 1))
    result, argv = recipes("cli", "--help")
    assert result.returncode == 0, result.stderr
    assert argv == ["run", "--extra", "source-11-99", "nmdc-lakehouse", "--help"]


def test_wrapper_does_not_need_a_host_python(recipes, tmp_path):
    # A python3 earlier on PATH that always fails stands in for a missing or pre-3.11 host Python.
    host = tmp_path / "host-python"
    host.mkdir()
    (host / "python3").write_text("#!/bin/sh\necho 'host python3 must not be used' >&2\nexit 1\n")
    (host / "python3").chmod(0o755)
    arguments = tmp_path / "uv-arguments.txt"
    env = {
        **os.environ,
        "PATH": f"{host}{os.pathsep}{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}",
        "UV_ARGUMENTS": str(arguments),
        "NMDC_SCHEMA_VERSION": "11.24",
    }
    result = subprocess.run(
        ["bash", "scripts/uv_with_source.sh", "run", "x"], cwd=tmp_path, env=env, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert arguments.read_text().splitlines() == ["run", "--extra", "source-11-24", "x"]


def test_recipes_run_python_only_through_uv():
    # A host python3 may be missing or older than the 3.13 that .python-version selects.
    recipe_lines = [line for line in (ROOT / "justfile").read_text().splitlines() if line.startswith((" ", "\t"))]
    assert not [
        line.strip()
        for line in recipe_lines
        if re.search(r"\bpython3?\b", line) and not re.search(r"uv run|\{\{ uv_run \}\}", line)
    ]
