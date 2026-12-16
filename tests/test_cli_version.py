from click.testing import CliRunner

import pocket_coffea
from pocket_coffea.__main__ import cli


def test_version_flag_prints_the_version():
    for flag in ("--version", "-v"):
        result = CliRunner().invoke(cli, [flag])
        assert result.exit_code == 0, result.output
        assert f"PocketCoffea version: {pocket_coffea.__version__}" in result.output
