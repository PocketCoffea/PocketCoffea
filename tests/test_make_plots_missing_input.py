import pytest
from omegaconf import OmegaConf

from pocket_coffea.scripts.plot.make_plots import make_plots


def test_missing_input_message_names_the_file_and_the_option(tmp_path):
    OmegaConf.save({"plotting_style": {}}, tmp_path / "parameters_dump.yaml")
    with pytest.raises(SystemExit) as error:
        make_plots.main(["--input-dir", str(tmp_path)], standalone_mode=False)
    message = str(error.value)
    assert str(tmp_path / "output_merged.coffea") in message
    assert "-i output_all.coffea" in message
