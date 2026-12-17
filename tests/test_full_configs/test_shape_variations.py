import pytest
import os
from pocket_coffea.utils.utils import load_config
from pocket_coffea.utils.configurator import Configurator
from pocket_coffea.parameters import defaults 
from pathlib import Path
from pocket_coffea.executors import executors_base as executors_lib
from coffea import processor
from coffea.processor import Runner
from coffea.util import load, save
import numpy as np
import awkward as ak
import hist
from coffea.nanoevents import NanoEventsFactory, NanoAODSchema
from pocket_coffea.parameters import defaults
from tests.utils import check_single_bin_shift, XROOTD_TIMEOUT


@pytest.fixture
def base_path() -> Path:
    """Get the current folder of the test"""
    return Path(__file__).parent


def test_shape_variations_JEC_run2(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory):
    monkeypatch.chdir(base_path / "test_shape_variations" )
    outputdir = tmp_path_factory.mktemp("test_shape_variations")
    config = load_config("config_JEC_Run2.py", save_config=True, outputdir=outputdir)
    assert isinstance(config, Configurator)

    run_options = defaults.get_default_run_options()["general"]
    run_options["limit-files"] = 1
    run_options["limit-chunks"] = 1
    run_options["chunksize"] = 500
    config.filter_dataset(run_options["limit-files"])

    executor_factory = executors_lib.get_executor_factory("iterative",
                                                          run_options=run_options,outputdir=outputdir)

    executor = executor_factory.get()

    run = Runner(
        executor=executor,
        xrootdtimeout=XROOTD_TIMEOUT,
        chunksize=run_options["chunksize"],
        maxchunks=run_options["limit-chunks"],
        schema=processor.NanoAODSchema,
        format="root"
    )
    output = run(config.filesets, treename="Events",
                 processor_instance=config.processor_instance)
    save(output, outputdir / "output_all.coffea")
    assert output is not None
    
    # Check the output
    h = output["variables"]['nJetGood']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    assert "AK4PFchs_JES_TotalUp" in h.axes["variation"]
    assert "AK4PFchs_JES_TotalDown" in h.axes["variation"]
    assert "AK4PFchs_JERUp" in h.axes["variation"]
    assert "AK4PFchs_JERDown" in h.axes["variation"]

    # Check that the output is different from the nominal
    H = output["variables"]['JetGood_pt']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    assert not np.isclose(H[{"cat":"baseline", "variation":"nominal"}].values().sum()/ H[{"cat":"baseline", "variation":"AK4PFchs_JES_TotalUp"}].values().sum(),  1.)


def test_shape_variations_bysubsample(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory):
    """
    Regression test for subsample-specific shape variations.

    Two subsamples (ele, ele2) have identical event selection cuts, but only ele
    is configured with jet calibration shape variations.  The test verifies:

    1. Axis isolation   — ele's histogram axis contains JES/JER variation labels;
                          ele2's axis does not.
    2. Nominal parity   — ele and ele2 produce identical nominal histograms (same cut).
    3. Shape effect     — ele's JES_TotalUp histogram differs from its nominal,
                          confirming the variation was actually filled.
    """
    monkeypatch.chdir(base_path / "test_shape_variations")
    if os.path.exists("jets_calibrator_JES_JER_Syst.pkl.gz"):
        os.remove("jets_calibrator_JES_JER_Syst.pkl.gz")
    outputdir = tmp_path_factory.mktemp("test_shape_variations_bysubsample")
    config = load_config("config_shape_var_bysubsample.py", save_config=True, outputdir=outputdir)
    assert isinstance(config, Configurator)

    run_options = defaults.get_default_run_options()["general"]
    run_options["limit-files"] = 1
    run_options["limit-chunks"] = 1
    run_options["chunksize"] = 500
    config.filter_dataset(run_options["limit-files"])

    executor_factory = executors_lib.get_executor_factory("iterative",
                                                          run_options=run_options, outputdir=outputdir)
    executor = executor_factory.get()
    run = Runner(
        executor=executor,
        xrootdtimeout=XROOTD_TIMEOUT,
        chunksize=run_options["chunksize"],
        maxchunks=run_options["limit-chunks"],
        schema=processor.NanoAODSchema,
        format="root",
    )
    output = run(config.filesets, treename="Events",
                 processor_instance=config.processor_instance)
    save(output, outputdir / "output_all.coffea")
    assert output is not None

    h_ele  = output["variables"]["nJetGood"]["TTTo2L2Nu__ele"]["TTTo2L2Nu_2018"]
    h_ele2 = output["variables"]["nJetGood"]["TTTo2L2Nu__ele2"]["TTTo2L2Nu_2018"]

    # 1. Axis isolation: ele has JES/JER variations, ele2 does not.
    assert "AK4PFchs_JES_TotalUp"   in h_ele.axes["variation"]
    assert "AK4PFchs_JES_TotalDown" in h_ele.axes["variation"]
    assert "AK4PFchs_JERUp"         in h_ele.axes["variation"]
    assert "AK4PFchs_JERDown"       in h_ele.axes["variation"]
    assert "AK4PFchs_JES_TotalUp"   not in h_ele2.axes["variation"]
    assert "AK4PFchs_JERUp"         not in h_ele2.axes["variation"]

    # 2. Nominal parity: identical cuts → identical nominal histograms.
    nom_ele  = h_ele[{"cat": "baseline", "variation": "nominal"}].values().sum()
    nom_ele2 = h_ele2[{"cat": "baseline", "variation": "nominal"}].values().sum()
    assert np.isclose(nom_ele, nom_ele2)

    # 3. Shape effect: JES_TotalUp must change the jet-pt distribution for ele.
    H_ele = output["variables"]["JetGood_pt"]["TTTo2L2Nu__ele"]["TTTo2L2Nu_2018"]
    nom  = H_ele[{"cat": "baseline", "variation": "nominal"}].values().sum()
    jesu = H_ele[{"cat": "baseline", "variation": "AK4PFchs_JES_TotalUp"}].values().sum()
    assert not np.isclose(nom / jesu, 1.0)


def test_shape_variations_and_weights_bysubsample(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory):
    """
    Regression test for the interaction between subsample-specific weight variations
    and common shape (JES) variations.

    Two subsamples (ele, ele2) have identical selection cuts.  Only ele receives
    subsample-specific weight SFs:
      - sf_custom_C  inclusive  (nominal=2, up=4, down=0.5)
      - sf_custom_D  bycategory 1btag  (nominal=3, up=5, down=0.7)
    Both subsamples share the common JES shape variation.

    Assertions
    ----------
    1. Axis isolation   — both axes contain JES/JER; only ele's axis contains
                          sf_custom_C/D variation labels.
    2. Nominal ratios   — ele/ele2 weighted counts == 2.0 (baseline) and 6.0 (1btag),
                          reflecting the inclusive and bycategory SFs.
    3. Weight variations — ele[sf_custom_CUp]/ele2[nominal] == 4.0 in baseline;
                           ele[sf_custom_DUp]/ele2[nominal] == 10.0 in 1btag
                           (sf_custom_C_nom * sf_custom_D_up = 2*5).
    4. Shape effect     — JES changes the jet-pt distribution for both subsamples.
    5. Shape+weight     — during the JES pass, subsample nominal weights are applied:
                          ele[JES_TotalUp]/ele2[JES_TotalUp] == 2.0 (baseline) and
                          6.0 (1btag).  This is the key interaction not tested elsewhere.
    """
    monkeypatch.chdir(base_path / "test_shape_variations")
    if os.path.exists("jets_calibrator_JES_JER_Syst.pkl.gz"):
        os.remove("jets_calibrator_JES_JER_Syst.pkl.gz")
    outputdir = tmp_path_factory.mktemp("test_shape_variations_and_weights_bysubsample")
    config = load_config("config_shape_var_and_weights_bysubsample.py", save_config=True, outputdir=outputdir)
    assert isinstance(config, Configurator)

    run_options = defaults.get_default_run_options()["general"]
    run_options["limit-files"] = 1
    run_options["limit-chunks"] = 1
    run_options["chunksize"] = 500
    config.filter_dataset(run_options["limit-files"])

    executor_factory = executors_lib.get_executor_factory("iterative",
                                                          run_options=run_options, outputdir=outputdir)
    executor = executor_factory.get()
    run = Runner(
        executor=executor,
        xrootdtimeout=XROOTD_TIMEOUT,
        chunksize=run_options["chunksize"],
        maxchunks=run_options["limit-chunks"],
        schema=processor.NanoAODSchema,
        format="root",
    )
    output = run(config.filesets, treename="Events",
                 processor_instance=config.processor_instance)
    save(output, outputdir / "output_all.coffea")
    assert output is not None

    h_ele  = output["variables"]["nJetGood"]["TTTo2L2Nu__ele"]["TTTo2L2Nu_2018"]
    h_ele2 = output["variables"]["nJetGood"]["TTTo2L2Nu__ele2"]["TTTo2L2Nu_2018"]

    # 1. Axis isolation.
    # JES is common → both subsamples have it.
    assert "AK4PFchs_JES_TotalUp"   in h_ele.axes["variation"]
    assert "AK4PFchs_JES_TotalDown" in h_ele.axes["variation"]
    assert "AK4PFchs_JES_TotalUp"   in h_ele2.axes["variation"]
    assert "AK4PFchs_JES_TotalDown" in h_ele2.axes["variation"]
    # Subsample SFs only in ele.
    assert "sf_sv_CUp"   in h_ele.axes["variation"]
    assert "sf_sv_CDown" in h_ele.axes["variation"]
    assert "sf_sv_DUp"   in h_ele.axes["variation"]
    assert "sf_sv_DDown" in h_ele.axes["variation"]
    assert "sf_sv_CUp"   not in h_ele2.axes["variation"]
    assert "sf_sv_CDown" not in h_ele2.axes["variation"]
    assert "sf_sv_DUp"   not in h_ele2.axes["variation"]
    assert "sf_sv_DDown" not in h_ele2.axes["variation"]

    # 2. Nominal weight ratios.
    # ele has sf_custom_C (nominal=2) → ratio ele/ele2 = 2.0 in baseline.
    # ele also has sf_custom_D (nominal=3) in 1btag → ratio = 2*3 = 6.0.
    nom_ele_base  = h_ele[{"cat": "baseline", "variation": "nominal"}].values().sum()
    nom_ele2_base = h_ele2[{"cat": "baseline", "variation": "nominal"}].values().sum()
    assert np.isclose(nom_ele_base / nom_ele2_base, 2.0, rtol=1e-3), \
        f"Expected ele/ele2 nominal ratio in baseline = 2.0, got {nom_ele_base / nom_ele2_base}"

    nom_ele_1b  = h_ele[{"cat": "1btag", "variation": "nominal"}].values().sum()
    nom_ele2_1b = h_ele2[{"cat": "1btag", "variation": "nominal"}].values().sum()
    assert np.isclose(nom_ele_1b / nom_ele2_1b, 6.0, rtol=1e-3), \
        f"Expected ele/ele2 nominal ratio in 1btag = 6.0, got {nom_ele_1b / nom_ele2_1b}"

    # 3. Weight variation correctness.
    # sf_sv_CUp (up=4): ele[sf_sv_CUp, baseline] / ele2[nominal, baseline] == 4.0
    ele_CUp   = h_ele[{"cat": "baseline", "variation": "sf_sv_CUp"}].values().sum()
    assert np.isclose(ele_CUp / nom_ele2_base, 4.0, rtol=1e-3), \
        f"Expected ele[sf_sv_CUp]/ele2[nominal] in baseline = 4.0, got {ele_CUp / nom_ele2_base}"

    # sf_sv_DUp (up=5): ele[sf_sv_DUp, 1btag] / ele2[nominal, 1btag]
    # == sf_sv_C_nom * sf_sv_D_up = 2 * 5 = 10.0
    ele_DUp  = h_ele[{"cat": "1btag", "variation": "sf_sv_DUp"}].values().sum()
    assert np.isclose(ele_DUp / nom_ele2_1b, 10.0, rtol=1e-3), \
        f"Expected ele[sf_sv_DUp]/ele2[nominal] in 1btag = 10.0, got {ele_DUp / nom_ele2_1b}"

    # 4. Shape effect: JES must shift the jet-pt distribution.
    H_ele = output["variables"]["JetGood_pt"]["TTTo2L2Nu__ele"]["TTTo2L2Nu_2018"]
    nom_pt  = H_ele[{"cat": "baseline", "variation": "nominal"}].values().sum()
    jesu_pt = H_ele[{"cat": "baseline", "variation": "AK4PFchs_JES_TotalUp"}].values().sum()
    assert not np.isclose(nom_pt / jesu_pt, 1.0), \
        "JES_TotalUp should shift the jet-pt distribution for ele"

    H_ele2 = output["variables"]["JetGood_pt"]["TTTo2L2Nu__ele2"]["TTTo2L2Nu_2018"]
    nom_pt2  = H_ele2[{"cat": "baseline", "variation": "nominal"}].values().sum()
    jesu_pt2 = H_ele2[{"cat": "baseline", "variation": "AK4PFchs_JES_TotalUp"}].values().sum()
    assert not np.isclose(nom_pt2 / jesu_pt2, 1.0), \
        "JES_TotalUp should shift the jet-pt distribution for ele2"

    # 5. Shape+weight interaction (key assertion).
    # During the JES pass, ele's nominal subsample weights must be applied.
    # ele[JES_TotalUp, baseline] / ele2[JES_TotalUp, baseline] == 2.0
    jesu_ele_base  = h_ele[{"cat": "baseline", "variation": "AK4PFchs_JES_TotalUp"}].values().sum()
    jesu_ele2_base = h_ele2[{"cat": "baseline", "variation": "AK4PFchs_JES_TotalUp"}].values().sum()
    assert np.isclose(jesu_ele_base / jesu_ele2_base, 2.0, rtol=1e-3), \
        f"Expected ele/ele2 JES_TotalUp ratio in baseline = 2.0, got {jesu_ele_base / jesu_ele2_base}"

    # ele[JES_TotalUp, 1btag] / ele2[JES_TotalUp, 1btag] == 6.0
    jesu_ele_1b  = h_ele[{"cat": "1btag", "variation": "AK4PFchs_JES_TotalUp"}].values().sum()
    jesu_ele2_1b = h_ele2[{"cat": "1btag", "variation": "AK4PFchs_JES_TotalUp"}].values().sum()
    assert np.isclose(jesu_ele_1b / jesu_ele2_1b, 6.0, rtol=1e-3), \
        f"Expected ele/ele2 JES_TotalUp ratio in 1btag = 6.0, got {jesu_ele_1b / jesu_ele2_1b}"


def test_shape_variations_JEC_run3(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory):
    monkeypatch.chdir(base_path / "test_shape_variations" )
    if os.path.exists("jets_calibrator_JES_JER_Syst.pkl.gz"):
        os.remove("jets_calibrator_JES_JER_Syst.pkl.gz")
    outputdir = tmp_path_factory.mktemp("test_shape_variations")
    config = load_config("config_JEC_Run3.py", save_config=True, outputdir=outputdir)
    assert isinstance(config, Configurator)

    run_options = defaults.get_default_run_options()["general"]
    run_options["limit-files"] = 1
    run_options["limit-chunks"] = 1
    run_options["chunksize"] = 500
    config.filter_dataset(run_options["limit-files"])

    executor_factory = executors_lib.get_executor_factory("iterative",
                                                          run_options=run_options,outputdir=outputdir)

    executor = executor_factory.get()

    run = Runner(
        executor=executor,
        xrootdtimeout=XROOTD_TIMEOUT,
        chunksize=run_options["chunksize"],
        maxchunks=run_options["limit-chunks"],
        schema=processor.NanoAODSchema,
        format="root"
    )
    output = run(config.filesets, treename="Events",
                 processor_instance=config.processor_instance)
    save(output, outputdir / "output_all.coffea")
    assert output is not None
    
    # Check that the MET is different from the reference as it is explicitely not c
    H = output["variables"]['MET_pt']['DATA_SingleEle']['DATA_EGamma_2023_EraD']
    ref_MET = np.load("comparison_arrays/MET_pt_DATA_SingleMuon__clean__DATA_SingleMuon_2018_EraA_baseline_nominal.npy")
    assert not np.allclose((H[{"cat":"baseline"}].values() - ref_MET), 0)


def test_shape_variations_ele_SS_run3(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory):
    monkeypatch.chdir(base_path / "test_shape_variations" )
    if os.path.exists("jets_calibrator_JES_JER_Syst.pkl.gz"):
        os.remove("jets_calibrator_JES_JER_Syst.pkl.gz")
    outputdir = tmp_path_factory.mktemp("test_shape_variations")
    config = load_config("config_eleSS_Run3.py", save_config=True, outputdir=outputdir)
    assert isinstance(config, Configurator)

    run_options = defaults.get_default_run_options()["general"]
    run_options["limit-files"] = 1
    run_options["limit-chunks"] = 1
    run_options["chunksize"] = 100
    config.filter_dataset(run_options["limit-files"])

    executor_factory = executors_lib.get_executor_factory("iterative",
                                                          run_options=run_options,outputdir=outputdir)

    executor = executor_factory.get()

    run = Runner(
        executor=executor,
        xrootdtimeout=XROOTD_TIMEOUT,
        chunksize=run_options["chunksize"],
        maxchunks=run_options["limit-chunks"],
        schema=processor.NanoAODSchema,
        format="root"
    )
    output = run(config.filesets, treename="Events",
                 processor_instance=config.processor_instance)
    save(output, outputdir / "output_all.coffea")
    assert output is not None
    
    # The scale correction changes the pT of every electron in data, by a few percent at most.
    # Compare the arrays (.value): `!=` between two column_accumulator objects is always True.
    columns = output["columns"]["DATA_SingleEle"]["DATA_EGamma_2023_EraD"]["baseline"]
    assert "nominal" in columns
    for variation, cols in columns.items():
        pt_orig = cols["ElectronGood_pt_original"].value
        pt = cols["ElectronGood_pt"].value
        assert len(pt) > 0, variation
        assert np.all(pt_orig != pt), variation
        np.testing.assert_allclose(pt, pt_orig, rtol=0.1, err_msg=variation)


def test_shape_variation_default_sequence(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory):
    monkeypatch.chdir(base_path / "test_shape_variations" )
    if os.path.exists("jets_calibrator_JES_JER_Syst.pkl.gz"):
        os.remove("jets_calibrator_JES_JER_Syst.pkl.gz")
    outputdir = tmp_path_factory.mktemp("test_shape_variations")
    config = load_config("config_allvars_JESall.py", save_config=True, outputdir=outputdir)
    assert isinstance(config, Configurator)

    run_options = defaults.get_default_run_options()["general"]
    run_options["limit-files"] = 1
    run_options["limit-chunks"] = 1
    run_options["chunksize"] = 200
    config.filter_dataset(run_options["limit-files"])

    executor_factory = executors_lib.get_executor_factory("iterative",
                                                          run_options=run_options,outputdir=outputdir)

    executor = executor_factory.get()

    run = Runner(
        executor=executor,
        xrootdtimeout=XROOTD_TIMEOUT,
        chunksize=run_options["chunksize"],
        maxchunks=run_options["limit-chunks"],
        schema=processor.NanoAODSchema,
        format="root"
    )
    output = run(config.filesets, treename="Events",
                 processor_instance=config.processor_instance)
    save(output, outputdir / "output_all.coffea")
    
  
    assert output is not None
    
    # Check the output
    params = config.parameters
    h = output["variables"]['nJetGood']['TTTo2L2Nu__ele']['TTTo2L2Nu_2018']
    for variation in params.jets_calibration.variations["AK4PFchs"]["2018"]:
        assert f"AK4PFchs_{variation}Up" in h.axes["variation"]
        assert f"AK4PFchs_{variation}Down" in h.axes["variation"]


def test_shape_variation_default_sequence_comparison_with_legacy_run2(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory):
    monkeypatch.chdir(base_path / "test_shape_variations" )
    if os.path.exists("jets_calibrator_JES_JER_Syst.pkl.gz"):
        os.remove("jets_calibrator_JES_JER_Syst.pkl.gz")
    outputdir = tmp_path_factory.mktemp("test_shape_variations")
    config = load_config("config_allvars_Run2.py", save_config=True, outputdir=outputdir)
    assert isinstance(config, Configurator)

    run_options = defaults.get_default_run_options()["general"]
    run_options["limit-files"] = 1
    run_options["limit-chunks"] = 1
    run_options["chunksize"] = 300
    config.filter_dataset(run_options["limit-files"])

    executor_factory = executors_lib.get_executor_factory("iterative",
                                                          run_options=run_options,outputdir=outputdir)

    executor = executor_factory.get()

    run = Runner(
        executor=executor,
        xrootdtimeout=XROOTD_TIMEOUT,
        chunksize=run_options["chunksize"],
        maxchunks=run_options["limit-chunks"],
        schema=processor.NanoAODSchema,
        format="root"
    )
    output = run(config.filesets, treename="Events",
                 processor_instance=config.processor_instance)
    save(output, outputdir / "output_all.coffea")
    
  
    assert output is not None
    
    params = config.parameters
       # Check the output
    h = output["variables"]['nJetGood']['TTTo2L2Nu']['TTTo2L2Nu_2018']

    for variation in params.jets_calibration.variations["AK4PFchs"]["2018"]:
        assert f"AK4PFchs_{variation}Up" in h.axes["variation"]
        assert f"AK4PFchs_{variation}Down" in h.axes["variation"]

    # Load the reference output
    ref_output = load("comparison_arrays/output_run2.coffea")
    # TODO: create new reference file with the variations inside
    # Then expand test to check the columns of each variation
    jet_pt_MC = ref_output["columns"]["TTTo2L2Nu"]["TTTo2L2Nu_2018"]["baseline"]["Jet_pt"].value
    jet_pt = output["columns"]["TTTo2L2Nu"]["TTTo2L2Nu_2018"]["baseline"]["nominal"]["Jet_pt"].value
    # The reference is regenerated with the default sequence, which re-sorts the nominal
    # jets by the corrected pt (see regenerate_references.py), so this is an
    # order-sensitive comparison.
    assert np.allclose(jet_pt, jet_pt_MC), "Jet pt values do not match with the reference output"
    # Check MET in MC
    # met_pt_MC = ref_output["columns"]["TTTo2L2Nu"]["TTTo2L2Nu_2018"]["baseline"]["MET_pt"].value
    # met_pt = output["columns"]["TTTo2L2Nu"]["TTTo2L2Nu_2018"]["baseline"]["nominal"]["MET_pt"].value
    # assert np.allclose(met_pt, met_pt_MC), "MET pt values do not match with the reference output"

    # Compare the histograms for JES and JER variations
    ref_H = ref_output["variables"]['JetGood_pt']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    H = output["variables"]['JetGood_pt']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    ref_values_up = ref_H[{"cat":"baseline", "variation":"AK4PFchs_JES_TotalUp"}].values()
    values_up = H[{"cat":"baseline", "variation":"AK4PFchs_JES_TotalUp"}].values()
    if not np.allclose(ref_values_up, values_up):
        assert check_single_bin_shift(ref_values_up, values_up), "JES Total Up variation should show up to a single bin shift pattern"
    
    ref_H = ref_output["variables"]['JetGood_pt']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    H = output["variables"]['JetGood_pt']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    ref_values_down = ref_H[{"cat":"baseline", "variation":"AK4PFchs_JES_TotalDown"}].values()
    values_down = H[{"cat":"baseline", "variation":"AK4PFchs_JES_TotalDown"}].values()
    if not np.allclose(ref_values_down, values_down):
        assert check_single_bin_shift(ref_values_down, values_down), "JES Total Down variation should show up to a single bin shift pattern"
    
    # ref_H = ref_output["variables"]['MET_pt']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    # H = output["variables"]['MET_pt']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    # ref_met_up = ref_H[{"cat":"baseline", "variation":"AK4PFchs_JES_TotalUp"}].values()
    # met_up = H[{"cat":"baseline", "variation":"AK4PFchs_JES_TotalUp"}].values()
    # if not np.allclose(ref_met_up, met_up):
    #     assert check_single_bin_shift(ref_met_up, met_up), "MET JES Total Up variation should show up to a single bin shift pattern"

    # ref_H = ref_output["variables"]['MET_pt']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    # H = output["variables"]['MET_pt']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    # ref_met_down = ref_H[{"cat":"baseline", "variation":"AK4PFchs_JES_TotalDown"}].values()
    # met_down = H[{"cat":"baseline", "variation":"AK4PFchs_JES_TotalDown"}].values()
    # if not np.allclose(ref_met_down, met_down):
    #     assert check_single_bin_shift(ref_met_down, met_down), "MET JES Total Down variation should show up to a single bin shift pattern"

    # # Check that the MET histograms only the jet_calibration variations
    # H = output["variables"]['MET_pt_2']['TTTo2L2Nu']['TTTo2L2Nu_2018']
    # assert H.axes["variation"].size == 3
    # assert H.axes["variation"].value(0) == "AK4PFchs_JES_TotalDown"
    # assert H.axes["variation"].value(1) == "AK4PFchs_JES_TotalUp"
    # assert H.axes["variation"].value(2) == "nominal"

def test_shape_variation_default_sequence_comparison_with_legacy_run3(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory):
    monkeypatch.chdir(base_path / "test_shape_variations")
    if os.path.exists("jets_calibrator_JES_JER_Syst.pkl.gz"):
        os.remove("jets_calibrator_JES_JER_Syst.pkl.gz")
    outputdir = tmp_path_factory.mktemp("test_shape_variations")
    config = load_config("config_allvars_Run3.py", save_config=True, outputdir=outputdir)
    assert isinstance(config, Configurator)

    run_options = defaults.get_default_run_options()["general"]
    run_options["limit-files"] = 1
    run_options["limit-chunks"] = 1
    run_options["chunksize"] = 300
    config.filter_dataset(run_options["limit-files"])

    executor_factory = executors_lib.get_executor_factory("iterative",
                                                          run_options=run_options,outputdir=outputdir)

    executor = executor_factory.get()

    run = Runner(
        executor=executor,
        xrootdtimeout=XROOTD_TIMEOUT,
        chunksize=run_options["chunksize"],
        maxchunks=run_options["limit-chunks"],
        schema=processor.NanoAODSchema,
        format="root"
    )
    output = run(config.filesets, treename="Events",
                 processor_instance=config.processor_instance)
    save(output, outputdir / "output_all.coffea")
    
    assert output is not None
    # Load the reference output
    ref_output = load("comparison_arrays/output_run3.coffea")

    jet_pt_MC = ref_output["columns"]["TTTo2L2Nu"]["TTTo2L2Nu_2023_postBPix"]["baseline"]["Jet_pt"].value
    jet_pt = output["columns"]["TTTo2L2Nu"]["TTTo2L2Nu_2023_postBPix"]["baseline"]["nominal"]["Jet_pt"].value

    # Some differences are expected as we may compare slightly different JEC versions
    assert np.allclose(jet_pt, jet_pt_MC, atol=0.8), "Jet pt values do not match with the reference output"
    # Check MET in MC
    met_pt_MC = ref_output["columns"]["TTTo2L2Nu"]["TTTo2L2Nu_2023_postBPix"]["baseline"]["PuppiMET_pt"].value
    met_pt = output["columns"]["TTTo2L2Nu"]["TTTo2L2Nu_2023_postBPix"]["baseline"]["nominal"]["PuppiMET_pt"].value
    assert np.allclose(met_pt, met_pt_MC, atol=0.8), "MET pt values do not match with the reference output"

    # Compare the histograms for JES and JER variations
    ref_H = ref_output["variables"]['JetGood_pt']['TTTo2L2Nu']['TTTo2L2Nu_2023_postBPix']
    H = output["variables"]['JetGood_pt']['TTTo2L2Nu']['TTTo2L2Nu_2023_postBPix']
    ref_values_up = ref_H[{"cat":"baseline", "variation":"AK4PFPuppi_JES_TotalUp"}].values()
    values_up = H[{"cat":"baseline", "variation":"AK4PFPuppi_JES_TotalUp"}].values()
    if not np.allclose(ref_values_up, values_up):
        assert check_single_bin_shift(ref_values_up, values_up), "JES Total Up variation should show up to a single bin shift pattern"
    
    ref_H = ref_output["variables"]['JetGood_pt']['TTTo2L2Nu']['TTTo2L2Nu_2023_postBPix']
    H = output["variables"]['JetGood_pt']['TTTo2L2Nu']['TTTo2L2Nu_2023_postBPix']
    ref_values_down = ref_H[{"cat":"baseline", "variation":"AK4PFPuppi_JES_TotalDown"}].values()
    values_down = H[{"cat":"baseline", "variation":"AK4PFPuppi_JES_TotalDown"}].values()
    if not np.allclose(ref_values_down, values_down):
        assert check_single_bin_shift(ref_values_down, values_down), "JES Total Down variation should show up to a single bin shift pattern"
    
    ref_H = ref_output["variables"]['MET_pt']['TTTo2L2Nu']['TTTo2L2Nu_2023_postBPix']
    H = output["variables"]['MET_pt']['TTTo2L2Nu']['TTTo2L2Nu_2023_postBPix']
    ref_met_up = ref_H[{"cat":"baseline", "variation":"AK4PFPuppi_JES_TotalUp"}].values()
    met_up = H[{"cat":"baseline", "variation":"AK4PFPuppi_JES_TotalUp"}].values()
    if not np.allclose(ref_met_up, met_up):
        assert check_single_bin_shift(ref_met_up, met_up), "MET JES Total Up variation should show up to a single bin shift pattern"

    ref_H = ref_output["variables"]['MET_pt']['TTTo2L2Nu']['TTTo2L2Nu_2023_postBPix']
    H = output["variables"]['MET_pt']['TTTo2L2Nu']['TTTo2L2Nu_2023_postBPix']
    ref_met_down = ref_H[{"cat":"baseline", "variation":"AK4PFPuppi_JES_TotalDown"}].values()
    met_down = H[{"cat":"baseline", "variation":"AK4PFPuppi_JES_TotalDown"}].values()
    if not np.allclose(ref_met_down, met_down):
        assert check_single_bin_shift(ref_met_down, met_down), "MET JES Total Down variation should show up to a single bin shift pattern"


    jet_pt_MC = ref_output["columns"]["DATA_SingleEle"]["DATA_EGamma_2023_EraD"]["baseline"]["Jet_pt"].value
    jet_pt = output["columns"]["DATA_SingleEle"]["DATA_EGamma_2023_EraD"]["baseline"]["nominal"]["Jet_pt"].value
    assert np.allclose(jet_pt, jet_pt_MC, atol=1.5), "Jet pt values do not match with the reference output"
    # Check MET in MC
    met_pt_MC = ref_output["columns"]["DATA_SingleEle"]["DATA_EGamma_2023_EraD"]["baseline"]["PuppiMET_pt"].value
    met_pt = output["columns"]["DATA_SingleEle"]["DATA_EGamma_2023_EraD"]["baseline"]["nominal"]["PuppiMET_pt"].value
    assert np.allclose(met_pt, met_pt_MC, atol=1.5), "MET pt values do not match with the reference output"


@pytest.mark.skip
def test_shape_variation_JEC_run3_pt_regression(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory):
    monkeypatch.chdir(base_path / "test_shape_variations" )
    if os.path.exists("jets_calibrator_JES_JER_Syst.pkl.gz"):
        os.remove("jets_calibrator_JES_JER_Syst.pkl.gz")
    outputdir = tmp_path_factory.mktemp("test_shape_variations")
    config = load_config("config_JEC_ptregr.py", save_config=True, outputdir=outputdir)
    assert isinstance(config, Configurator)

    run_options = defaults.get_default_run_options()["general"]
    run_options["limit-files"] = 1
    run_options["limit-chunks"] = 1
    run_options["chunksize"] = 200
    config.filter_dataset(run_options["limit-files"])

    executor_factory = executors_lib.get_executor_factory("iterative",
                                                          run_options=run_options,outputdir=outputdir)

    executor = executor_factory.get()

    run = Runner(
        executor=executor,
        xrootdtimeout=XROOTD_TIMEOUT,
        chunksize=run_options["chunksize"],
        maxchunks=run_options["limit-chunks"],
        schema=processor.NanoAODSchema,
        format="root"
    )
    output = run(config.filesets, treename="Events",
                 processor_instance=config.processor_instance)
    save(output, outputdir / "output_all.coffea")

    assert output is not None
    
