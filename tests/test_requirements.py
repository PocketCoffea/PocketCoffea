"""Checks on the declared dependencies (requirements.txt and pyproject.toml)."""
from pathlib import Path

import pytest
from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet

try:
    import tomllib
except ImportError:  # Python < 3.11
    tomllib = pytest.importorskip("tomli")

ROOT = Path(__file__).resolve().parent.parent
PYPROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text())


def _requirements():
    lines = (ROOT / "requirements.txt").read_text().splitlines()
    return [Requirement(line) for line in (l.split("#")[0].strip() for l in lines) if line]


REQUIREMENTS = _requirements()


def _python_versions():
    """The minor Python versions that requires-python admits."""
    spec = SpecifierSet(PYPROJECT["project"]["requires-python"])
    return [v for v in (f"3.{minor}" for minor in range(6, 20)) if spec.contains(f"{v}.0")]


def test_markers_can_apply():
    versions = _python_versions()
    assert versions
    for req in REQUIREMENTS:
        if req.marker is None:
            continue
        assert any(
            req.marker.evaluate({"python_version": v, "python_full_version": f"{v}.0"}) for v in versions
        ), f"{req}: marker false for every admitted Python {versions}"


def test_classifiers_describe_the_package():
    classifiers = PYPROJECT["project"]["classifiers"]
    # XRootD has no Windows wheels: not OS independent
    assert "Operating System :: OS Independent" not in classifiers
    assert "Development Status :: 1 - Planning" not in classifiers


def _requirement(name):
    matches = [r for r in REQUIREMENTS if r.name.lower() == name.lower()]
    assert len(matches) == 1, f"{name} listed {len(matches)} times in requirements.txt"
    return matches[0]


def test_mplhep_below_1():
    # The plotting code calls mplhep.exp_cms.lumitext, mplhep.plot.ylow and
    # mplhep.plot.yscale_legend, which mplhep 1.0 removed (issue #511). Lift the bound
    # together with the move to mplhep 1 (pull request #513).
    spec = _requirement("mplhep").specifier
    assert spec.contains("0.4.1")
    assert not spec.contains("1.0.0")
