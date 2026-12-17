"""Configurator.clone(), from which the manual-job executors make the configuration of the jobs."""
import os
import subprocess
import sys

import pytest

import pocket_coffea
from pocket_coffea.executors.executors_manual_jobs import SHARED_CONFIG_NAME, ExecutorFactoryManualABC
from pocket_coffea.utils.configurator import Configurator
from pocket_coffea.utils.utils import load_config

CONFIG = '''
from omegaconf import OmegaConf
from pocket_coffea.utils.configurator import Configurator
from pocket_coffea.workflows.base import BaseProcessorABC


class MyConfigurator(Configurator):
    def __getstate__(self):
        return {**self.__dict__, "pickled_by": "MyConfigurator"}


cfg = MyConfigurator(
    workflow=BaseProcessorABC,
    parameters=OmegaConf.create({"a": 1}),
    datasets={"jsons": []},
    skim=["skim"], preselections=["presel"], categories={"cat": ["cut"]},
    weights={"common": {}}, weights_classes=["weight"], calibrators=["calibrator"],
    variations={"weights": {}}, variables={"var": "hist"}, columns={"common": {}},
    workflow_options={"option": 1}, save_skimmed_files="skim_dir", do_postprocessing=False,
)
'''


@pytest.fixture
def config(tmp_path):
    path = tmp_path / "config.py"
    path.write_text(CONFIG)
    return load_config(str(path), do_load=False, save_config=False)


def test_clone_keeps_the_class_and_the_configuration(config):
    config.loaded = True
    copy = config.clone()
    assert copy is not config
    assert type(copy) is type(config) and type(copy).__name__ == "MyConfigurator"
    assert not copy.loaded
    for name in ("workflow", "workflow_options", "parameters", "datasets_cfg", "skim_cfg", "preselections_cfg",
                 "categories_cfg", "weights_cfg", "weights_classes", "calibrators", "variations_cfg", "variables",
                 "columns_cfg", "save_skimmed_files", "save_skimmed_files_folder", "do_postprocessing"):
        assert getattr(copy, name) == getattr(config, name), name


def test_clone_of_a_configurator(config):
    config.__class__ = Configurator
    assert type(config.clone()) is Configurator


def test_jobs_load_the_subclass(config, tmp_path):
    """The pickle of the jobs holds the subclass, and loads in a process that has no config file."""

    class Factory(ExecutorFactoryManualABC):
        def __init__(self):
            self.config = config
            self.jobs_dir = self.outputdir = str(tmp_path)

        def get(self):
            pass

        def prepare_jobs(self, splits):
            pass

        def submit_jobs(self, jobs):
            pass

        def recreate_jobs(self, jobs):
            pass

    Factory().write_job_inputs([{}], {"jobs_list": {}})
    os.remove(tmp_path / "config.py")

    code = ("import cloudpickle, sys; cfg = cloudpickle.load(open(sys.argv[1], 'rb')); "
            "print(type(cfg).__name__, cfg.pickled_by, cfg.filesets_loaded)")
    env = {**os.environ, "PYTHONPATH": os.path.dirname(os.path.dirname(pocket_coffea.__file__))}
    result = subprocess.run([sys.executable, "-c", code, str(tmp_path / SHARED_CONFIG_NAME)],
                            capture_output=True, text=True, env=env, cwd="/")
    assert result.returncode == 0, result.stderr
    assert result.stdout.split()[-3:] == ["MyConfigurator", "MyConfigurator", "True"]
