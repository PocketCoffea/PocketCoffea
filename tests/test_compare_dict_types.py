"""Tests for compare_dict_types, which merge_outputs uses to refuse merging outputs
whose values differ in type."""
import numpy as np

from pocket_coffea.utils.filter_output import compare_dict_types

# Small integer keys iterate in a fixed order (1 then 2), so the mismatched entry
# is always followed by a matching one.


def test_mismatch_in_earlier_nested_dict_is_reported(capsys):
    d1 = {1: {"DATA": np.float32(1.0)}, 2: {"DATA": 2.0}}
    d2 = {1: {"DATA": np.float64(1.0)}, 2: {"DATA": 2.0}}
    assert compare_dict_types(d1, d2)
    assert "Type mismatch at '1.DATA'" in capsys.readouterr().out


def test_mismatch_in_earlier_list_item_is_reported(capsys):
    d1 = {"sum_genweights": [np.float32(1.0), 2.0]}
    d2 = {"sum_genweights": [1.0, 2.0]}
    assert compare_dict_types(d1, d2)
    assert "Type mismatch at 'sum_genweights[0]'" in capsys.readouterr().out


def test_mismatch_deep_inside_list_of_dicts_is_reported():
    d1 = {"a": [{1: {"x": np.float32(1.0)}, 2: {"x": 1}}, {"y": 1}]}
    d2 = {"a": [{1: {"x": 1.0}, 2: {"x": 1}}, {"y": 1}]}
    assert compare_dict_types(d1, d2)


def test_matching_types_report_no_mismatch():
    d1 = {1: {"DATA": 1.0}, 2: [1, {"x": "a"}], "only_in_d1": 1}
    d2 = {1: {"DATA": 2.0}, 2: [3, {"x": "b"}]}
    assert not compare_dict_types(d1, d2)
