"""The `pocket-coffea` group imports the module of a subcommand only when that subcommand is used."""
import subprocess
import sys

import click
import pytest
from click.testing import CliRunner

from pocket_coffea.__main__ import cli

COMMANDS = ["build-datasets", "check-jobs", "dataset-discovery-cli", "hadd-skimmed-files", "inspect-job", "make-config",
            "make-plots", "merge-columns", "merge-outputs", "plot-cutflow", "print-parameters", "run", "split-output"]
PRINT_HEAVY = "print([m for m in ('coffea', 'awkward', 'matplotlib', 'pyarrow', 'omegaconf') if m in sys.modules])"


def run_python(code):
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_help_lists_every_command_and_imports_none():
    out = run_python("import sys\nfrom pocket_coffea.__main__ import cli\n"
                     f"cli(['--help'], standalone_mode=False)\n{PRINT_HEAVY}")
    listed = [line.split()[0] for line in out.split("Commands:")[1].splitlines() if line.startswith("  ")]
    assert [name for name in listed if name in COMMANDS] == COMMANDS
    assert out.splitlines()[-1] == "[]"


def test_a_command_that_cannot_be_imported_does_not_stop_the_others():
    """plot_utils reads /cvmfs when it is imported, so make-plots cannot start on a machine without it."""
    run_python("import sys\nsys.modules['pocket_coffea.utils.plot_utils'] = None\n"
               "from pocket_coffea.__main__ import cli\n"
               "cli(['merge-outputs', '--help'], standalone_mode=False)\n"
               "try:\n    cli(['make-plots', '--help'], standalone_mode=False)\n"
               "except ImportError as error:\n    assert 'plot_utils' in str(error)\n"
               "else:\n    raise AssertionError('make-plots was not imported')\n")


@pytest.mark.parametrize("name", COMMANDS)
def test_command_loads_and_has_the_help_of_the_list(name):
    command = cli.commands[name]
    assert isinstance(command, click.Command)
    result = CliRunner().invoke(cli, [name, "--help"])
    assert result.exit_code == 0, result.output
    assert f" {name} [OPTIONS]" in result.output
    own_help = command.get_short_help_str(200)
    if own_help:
        context = click.Context(cli, terminal_width=200, max_content_width=200)
        assert f"  {name} " in cli.get_help(context)
        assert own_help in cli.get_help(context)


def test_all_commands_are_known():
    assert sorted(cli.commands) == COMMANDS
    assert all(isinstance(command, click.Command) for _, command in cli.commands.items())


def test_unknown_command():
    result = CliRunner().invoke(cli, ["no-such-command"])
    assert result.exit_code == 2
    assert "No such command 'no-such-command'" in result.output
