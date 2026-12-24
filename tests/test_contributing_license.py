"""Pin CONTRIBUTING/LICENSE to the repo so the docs cannot drift.

Every command CONTRIBUTING tells a contributor to run must name a real
module with a ``__main__`` entry point, the extras it installs must
exist in pyproject, and the license named in pyproject must match the
LICENSE file.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTRIBUTING = (ROOT / "CONTRIBUTING.md").read_text(encoding="utf-8")
LICENSE = (ROOT / "LICENSE").read_text(encoding="utf-8")
PYPROJECT = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
README = (ROOT / "README.md").read_text(encoding="utf-8")


def test_every_documented_module_command_is_runnable():
    modules = set(re.findall(r"python -m (healthcare_de\.\w+)", CONTRIBUTING))
    assert modules, "CONTRIBUTING documents no module commands"
    for module in modules:
        source = ROOT / "src" / (module.replace(".", "/") + ".py")
        assert source.exists(), f"{module} documented but {source} missing"
        assert '__name__ == "__main__"' in source.read_text(encoding="utf-8"), (
            f"{module} documented as runnable but has no __main__ guard"
        )


def test_documented_flags_exist_in_the_module():
    # --logical-date (pipeline) and --update-readme (results) are the
    # two flags CONTRIBUTING passes; both must be real argparse options.
    for flag, module in [
        ("--logical-date", "pipeline"),
        ("--update-readme", "results"),
    ]:
        assert flag in CONTRIBUTING
        source = (ROOT / "src" / "healthcare_de" / f"{module}.py").read_text(
            encoding="utf-8"
        )
        assert f'"{flag}"' in source, f"{flag} not defined in {module}.py"


def test_documented_extras_exist_in_pyproject():
    extras = set(re.findall(r'pip install -e "\.\[(\w+)\]"', CONTRIBUTING))
    assert extras == {"dev", "spark"}
    for extra in extras:
        assert re.search(rf"^{extra} = \[", PYPROJECT, re.MULTILINE), (
            f"extra [{extra}] documented but not in pyproject"
        )


def test_license_is_mit_and_matches_pyproject():
    assert LICENSE.startswith("MIT License")
    assert "Copyright (c) 2026 Shivateja Badugu" in LICENSE
    assert 'license = { text = "MIT" }' in PYPROJECT


def test_contributing_states_the_project_invariants():
    lowered = CONTRIBUTING.lower()
    for phrase in [
        "synthetic data only",
        "deterministic seeds",
        "quarantine",
        "idempotent by logical date",
        "python -m pytest",
    ]:
        assert phrase in lowered, f"CONTRIBUTING missing invariant: {phrase}"


def test_readme_roadmap_marks_contributing_license_done():
    assert "- [x] CONTRIBUTING + LICENSE polish" in README
