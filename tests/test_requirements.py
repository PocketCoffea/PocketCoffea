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


# --- imports and declarations --------------------------------------------------------

PACKAGE = ROOT / "pocket_coffea"

# Import name -> distribution, for the modules whose distribution is not installed here
# or whose names differ.
MODULE_TO_DISTRIBUTION = {
    "yaml": "PyYAML",
    "XRootD": "xrootd",
    "pyxrootd": "xrootd",
    "rucio": "rucio-clients",
    "dask_jobqueue": "dask-jobqueue",
    "dask_lxplus": "dask-lxplus",
    "sklearn": "scikit-learn",
}

# Imported, but intentionally not declared: they come with a declared package.
TRANSITIVE = {
    "cycler": "matplotlib",
    "urllib3": "requests",
    "luigi": "law",
}

# Imported by modules that run only at one facility, whose environment provides them.
SITE_PROVIDED = {
    "ROOT",  # hadd-skimmed-files --check falls back without it
    "coffea_casa",  # executors_casa
    "dask_gateway",  # executors_purdue_af
    "prometheus_client",  # executors_purdue_af
    "lpcjobqueue",  # executors_lpc
    "lhapdf",  # lib/reconstruction.py
}

# Imports that cannot work in any environment (DEP-010): not a missing declaration.
BROKEN = {"parameters", "weights"}

# Imported but not declared yet; each later fix removes its names (temporary).
KNOWN_UNDECLARED = set()


def _third_party_imports():
    """{top-level module: [files]} imported anywhere under pocket_coffea/."""
    import ast
    import sys

    found = {}
    for path in sorted(PACKAGE.rglob("*.py")):
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names = [node.module]
            else:
                continue
            for name in names:
                top = name.split(".")[0]
                if top == "pocket_coffea" or top in sys.stdlib_module_names:
                    continue
                found.setdefault(top, []).append(str(path.relative_to(ROOT)))
    return found


def _canonical(name):
    from packaging.utils import canonicalize_name

    return canonicalize_name(name)


def _declared_distributions():
    """Canonical names of requirements.txt plus every extra."""
    names = {_canonical(r.name) for r in REQUIREMENTS}
    for extra in PYPROJECT["project"].get("optional-dependencies", {}).values():
        names |= {_canonical(Requirement(r).name) for r in extra}
    return names


def _distribution_of(module):
    import importlib.metadata as md

    if module in MODULE_TO_DISTRIBUTION:
        return MODULE_TO_DISTRIBUTION[module]
    installed = md.packages_distributions().get(module)
    return installed[0] if installed else module


@pytest.mark.skipif(not hasattr(__import__("sys"), "stdlib_module_names"), reason="needs Python >= 3.10")
def test_every_import_is_declared():
    declared = _declared_distributions()
    skip = set(TRANSITIVE) | SITE_PROVIDED | BROKEN | KNOWN_UNDECLARED
    missing = {
        module: files[:3]
        for module, files in _third_party_imports().items()
        if module not in skip and _canonical(_distribution_of(module)) not in declared
    }
    assert not missing, f"imported but not declared in requirements.txt or an extra: {missing}"


def test_transitive_carriers_are_declared():
    declared = _declared_distributions()
    for module, carrier in TRANSITIVE.items():
        assert _canonical(carrier) in declared, f"{module} is expected to come with {carrier}"


# Required but not imported by name: why each one is needed.
INDIRECT = {
    "setuptools": "uproot 4 imports pkg_resources; <71 keeps it (DEP-012)",
    "boost-histogram": "version floor for hist",
    "zstandard": "uproot needs it to write the ZSTD-compressed skims (workflows/base.py)",
}

KNOWN_UNUSED = set()


@pytest.mark.skipif(not hasattr(__import__("sys"), "stdlib_module_names"), reason="needs Python >= 3.10")
def test_every_requirement_is_used():
    imported = {_canonical(_distribution_of(m)) for m in _third_party_imports()}
    unused = [
        r.name
        for r in REQUIREMENTS
        if _canonical(r.name) not in imported
        and _canonical(r.name) not in INDIRECT
        and _canonical(r.name) not in KNOWN_UNUSED
    ]
    assert not unused, f"required by requirements.txt but imported by no file under pocket_coffea/: {unused}"


def test_zstandard_required():
    # Skims are written with uproot.ZSTD compression; uproot 4 and coffea 0.7 do not
    # require zstandard, so without it every chunk with events to write fails.
    _requirement("zstandard")
    assert "uproot.ZSTD(" in (PACKAGE / "workflows" / "base.py").read_text()


def test_keras_not_required():
    # keras needs a backend to import at all: it is in the "ml" extra, and the image
    # sets KERAS_BACKEND=torch
    assert "keras" not in {_canonical(r.name) for r in REQUIREMENTS}
    assert "keras" in {_canonical(Requirement(r).name) for r in PYPROJECT["project"]["optional-dependencies"]["ml"]}
    assert "ENV KERAS_BACKEND=torch" in (ROOT / "Dockerfile").read_text()


# Packages of the extras: a plain install does not have them.
OPTIONAL_MODULES = ["law", "luigi", "parsl", "onnxruntime", "keras", "parton", "xgboost"]

# What a plain install must be able to import: the CLI, the processor, plotting and
# dataset building.
CORE_MODULES = [
    "pocket_coffea.__main__",
    "pocket_coffea.scripts.runner",
    "pocket_coffea.workflows.base",
    "pocket_coffea.utils.plot_utils",
    "pocket_coffea.scripts.dataset.build_datasets",
    "pocket_coffea.utils.dataset",
    "pocket_coffea.scripts.merge_outputs",
]


def _import_with_hidden(modules, hidden):
    """Import ``modules`` in a fresh interpreter in which ``hidden`` cannot be imported."""
    import subprocess
    import sys

    code = (
        "import sys\n"
        f"for name in {hidden!r}: sys.modules[name] = None\n"
        f"for module in {modules!r}: __import__(module)\n"
    )
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, cwd=ROOT)


def test_core_imports_without_optional_packages():
    result = _import_with_hidden(CORE_MODULES, OPTIONAL_MODULES)
    assert result.returncode == 0, result.stderr[-2000:]


def test_optional_packages_are_extras():
    extras = PYPROJECT["project"]["optional-dependencies"]
    required = {_canonical(r.name) for r in REQUIREMENTS}
    for name in ("parsl", "law", "onnxruntime", "parton", "pytest-xdist"):
        assert _canonical(name) not in required, f"{name} should be an extra, not required"
    assert "parsl" in extras["parsl"] and "law" in extras["law"] and "parton" in extras["parton"]
    assert "onnxruntime" in extras["ml"]
    assert "pytest-xdist" in extras["test"]


def test_xgboost_in_ml_extra():
    # lib/xgboost_evaluator.py (prompt-MVA leptons) imports it. The committed models,
    # saved by xgboost 3.0.4, give identical scores with 2.0.3 and 2.1.4; 3.x needs
    # Python >= 3.10, so the bound must admit 2.x for Python 3.9.
    (req,) = [Requirement(r) for r in PYPROJECT["project"]["optional-dependencies"]["ml"]
              if Requirement(r).name == "xgboost"]
    assert req.specifier.contains("2.0.3") and not req.specifier.contains("1.7.6")


DASK_MODULES = ["dask", "distributed", "dask_jobqueue", "dask_lxplus"]


def _executor_modules():
    return sorted(p.stem for p in (PACKAGE / "executors").glob("executors_*.py"))


def test_executor_modules_import_without_dask():
    # Each module also holds iterative/futures, parsl or manual condor executors: only
    # the dask factories' setup() may need dask.
    failed = {}
    for module in _executor_modules():
        result = _import_with_hidden([f"pocket_coffea.executors.{module}"], DASK_MODULES)
        if result.returncode != 0:
            failed[module] = (result.stderr.strip().splitlines() or ["?"])[-1]
    assert not failed, failed


def test_dask_extras_complete():
    extras = PYPROJECT["project"]["optional-dependencies"]
    names = lambda extra: {_canonical(Requirement(r).name) for r in extras[extra]}  # noqa: E731
    assert {"dask", "distributed", "dask-jobqueue"} <= names("dask")
    assert names("dask") | {"dask-lxplus"} <= names("dask-lxplus")


def test_dask_bounds_admit_the_last_release_for_python_3_9():
    # dask and distributed 2024.8.0 are the last releases that support Python 3.9
    if not SpecifierSet(PYPROJECT["project"]["requires-python"]).contains("3.9.0"):
        pytest.skip("Python 3.9 is not supported")
    extras = PYPROJECT["project"]["optional-dependencies"]
    for req in map(Requirement, extras["dask"] + extras["dask-lxplus"]):
        if req.name in ("dask", "distributed"):
            assert req.specifier.contains("2024.8.0"), req
