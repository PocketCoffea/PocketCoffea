from pocket_coffea.scripts.check_jobs import _resolve_jobs_folder


def test_descends_into_job_of_runner_output_dir(tmp_path):
    (tmp_path / "job").mkdir()
    (tmp_path / "logfile.log").write_text("")
    (tmp_path / "config.pkl").write_text("")
    assert _resolve_jobs_folder(tmp_path) == tmp_path / "job"


def test_keeps_a_jobs_dir(tmp_path):
    (tmp_path / "jobs_config.yaml").write_text("")
    assert _resolve_jobs_folder(tmp_path) == tmp_path
