"""Errors reach the user with their message. `raise "text"`, `raise("text")` and
`raise NotImplemented` end in a TypeError about exceptions instead."""
import ast
from pathlib import Path
from types import SimpleNamespace

import pytest

import pocket_coffea
from pocket_coffea.lib.leptons import get_dilepton
from pocket_coffea.utils.utils import get_nano_version


def _is_not_an_exception(node):
    if isinstance(node, ast.Call):
        node = node.func
    return (isinstance(node, (ast.Constant, ast.JoinedStr))
            or (isinstance(node, ast.Name) and node.id == "NotImplemented"))


def test_every_raise_raises_an_exception():
    package = Path(pocket_coffea.__file__).parent
    bad = [
        f"{path.relative_to(package)}:{node.lineno}"
        for path in sorted(package.rglob("*.py"))
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.Raise) and _is_not_an_exception(node.exc)
    ]
    assert bad == []


@pytest.mark.parametrize("value", ["v12", None])
def test_nano_version_that_is_not_a_number(value):
    events = SimpleNamespace(metadata={"nano_version": value})
    with pytest.raises(ValueError, match=f"nano_version needs to be convertible to an integer, got {value!r}"):
        get_nano_version(events, {}, "2022_preEE")


def test_nano_version_given_as_a_string():
    assert get_nano_version(SimpleNamespace(metadata={"nano_version": "12"}), {}, "2022_preEE") == 12


def test_dilepton_without_any_collection():
    with pytest.raises(ValueError, match="either muon or electron collection"):
        get_dilepton(None, None)
