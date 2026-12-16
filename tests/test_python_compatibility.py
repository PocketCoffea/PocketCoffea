"""The code must run on the oldest Python that requires-python admits.

The CI runs on one Python version only, so constructs that need Python 3.10 are searched
for in the source.
"""
import ast
import inspect
import re
from pathlib import Path

import pytest

from pocket_coffea.utils.stat.processes import DataProcess, MCProcess

ROOT = Path(__file__).resolve().parent.parent
MINIMUM = tuple(
    int(n) for n in re.search(r'requires-python = ">=(\d+)\.(\d+)', (ROOT / "pyproject.toml").read_text()).groups()
)


def _is_union(annotation):
    return annotation is not None and any(
        isinstance(n, ast.BinOp) and isinstance(n.op, ast.BitOr) for n in ast.walk(annotation)
    )


def needs_python_3_10(source):
    """Lines of ``source`` that fail before Python 3.10: syntax, ``X | Y`` in an annotation
    evaluated at import, and the dataclass options added in 3.10."""
    try:
        tree = ast.parse(source, feature_version=(3, 9))
    except SyntaxError as e:
        return [(e.lineno, e.msg)]
    postponed = any(
        isinstance(n, ast.ImportFrom) and n.module == "__future__" and "annotations" in [a.name for a in n.names]
        for n in tree.body
    )
    found = []

    def visit(node, in_function):
        is_function = isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        annotations = []
        if is_function:
            annotations.append(node.returns)
        elif isinstance(node, ast.arg) or (isinstance(node, ast.AnnAssign) and not in_function):
            # the annotations of local variables are never evaluated
            annotations.append(node.annotation)
        if not postponed and any(map(_is_union, annotations)):
            found.append((node.lineno, "X | Y in an annotation"))
        if isinstance(node, ast.Call) and ast.unparse(node.func).split(".")[-1] == "dataclass":
            found.extend((node.lineno, f"dataclass({k.arg}=...)") for k in node.keywords
                         if k.arg in ("kw_only", "slots", "match_args"))
        for child in ast.iter_child_nodes(node):
            visit(child, in_function=is_function or (in_function and not isinstance(node, ast.ClassDef)))

    visit(tree, in_function=False)
    return found


@pytest.mark.skipif(MINIMUM >= (3, 10), reason="Python 3.9 is not supported")
def test_no_construct_needs_python_3_10():
    found = {}
    for path in sorted((ROOT / "pocket_coffea").rglob("*.py")):
        lines = needs_python_3_10(path.read_text())
        if lines:
            found[str(path.relative_to(ROOT))] = lines
    assert not found


@pytest.mark.parametrize("source, n", [
    ("def f(a: int | None): pass", 1),
    ("def f() -> list[str] | None: pass", 1),
    ("class A:\n    x: int | str = 0", 1),
    ("@dataclass(kw_only=True)\nclass A: pass", 1),
    ("match x:\n    case 1: pass", 1),
    ("from __future__ import annotations\ndef f(a: int | None): pass", 0),
    ("def f():\n    x: int | None = None", 0),
    ("def f(a: list[int]): return a | 1", 0),
])
def test_the_search_finds_the_constructs(source, n):
    assert len(needs_python_3_10(source)) == n


@pytest.mark.parametrize("cls, required, optional", [
    (MCProcess, {"is_signal": True, "years": ["2018"]}, {"has_rateParam": False}),
    (DataProcess, {"years": ["2018"]}, {"round_counts": False}),
])
def test_process_arguments(cls, required, optional):
    """name, samples and label can be positional; the others are keyword-only, and those
    without a default are required."""
    process = cls("tt", ("a", "b"), **required)
    assert (process.name, process.samples, process.label) == ("tt", ["a", "b"], "tt")
    assert process.is_data is (cls is DataProcess)
    for name, value in {**required, **optional}.items():
        assert getattr(process, name) == value
        assert f"{name}={value!r}" in repr(process)
        assert inspect.signature(cls).parameters[name].kind is inspect.Parameter.KEYWORD_ONLY
    assert process == cls(name="tt", samples=["a", "b"], label="tt", **required, **optional)
    for name in required:
        with pytest.raises(TypeError, match=name):
            cls("tt", ["a"], **{k: v for k, v in required.items() if k != name})
