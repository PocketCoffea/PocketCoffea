from pocket_coffea.utils.cutflow_utils import aggregate_by_sample


CUTFLOW = {
    "initial": {"d": 1000},
    "skim": {"d": 800},
    "presel": {"d": {"nominal": 600, "JES_TotalUp": 610}},
    "baseline": {"d": {"s": {"nominal": 400, "JES_TotalUp": 405}}},
}
METADATA = {"d": {"sample": "s", "year": "2018"}}


def test_presel_variation_dict_is_counted():
    out = aggregate_by_sample(CUTFLOW, ["presel"], METADATA)
    assert out["all"]["s"]["presel"] == 600


def test_all_steps_are_aggregated_with_the_nominal_variation():
    out = aggregate_by_sample(CUTFLOW, ["initial", "skim", "presel", "baseline"], METADATA)
    assert dict(out["all"]["s"]) == {"initial": 1000, "skim": 800, "presel": 600, "baseline": 400}
