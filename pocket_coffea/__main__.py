import importlib

import click
from rich import print

import pocket_coffea
# The subcommands: name, "module:attribute" of the click command, line in `pocket-coffea --help`.
# A module is imported only when its command is used: all of them together take seconds to import,
# and one that cannot be imported must not stop the other commands.
COMMANDS = {
    "build-datasets": (
        "pocket_coffea.scripts.dataset.build_datasets:build_datasets",
        "Build dataset fileset in json format",
    ),
    "check-jobs": (
        "pocket_coffea.scripts.check_jobs:check_jobs",
        "Monitor and resubmit the jobs of a manual-job executor",
    ),
    "dataset-discovery-cli": (
        "pocket_coffea.scripts.dataset.dataset_query:dataset_discovery_cli",
        "CLI for interactive dataset discovery.",
    ),
    "hadd-skimmed-files": (
        "pocket_coffea.scripts.hadd_skimmed_files:hadd_skimmed_files",
        "Regroup skimmed datasets by joining different files (like hadd for ROOT files)",
    ),
    "inspect-job": (
        "pocket_coffea.scripts.inspect_job:inspect_job",
        "Print the content of a job (jobs_dir/fileset_job_*.json).",
    ),
    "make-config": (
        "pocket_coffea.scripts.make_config:make_config",
        "Create a template for an analysis configuration with PocketCoffea",
    ),
    "make-plots": (
        "pocket_coffea.scripts.plot.make_plots:make_plots",
        "Plot histograms produced by PocketCoffea processors",
    ),
    "merge-columns": (
        "pocket_coffea.scripts.merge_columns:main",
        "Merge chunks of exported columns.",
    ),
    "merge-outputs": (
        "pocket_coffea.scripts.merge_outputs:main",
        "Merge coffea output files",
    ),
    "plot-cutflow": (
        "pocket_coffea.scripts.plot.plot_cutflow:plot_cutflow",
        "Plot cutflow histograms from PocketCoffea output files.",
    ),
    "print-parameters": (
        "pocket_coffea.scripts.print_parameters:print_parameters",
        "Print the parameters from the PocketCoffea configuration",
    ),
    "run": (
        "pocket_coffea.scripts.runner:run",
        "Run an analysis on NanoAOD files using PocketCoffea processors",
    ),
    "split-output": (
        "pocket_coffea.scripts.split_output:main",
        "Split coffea output files",
    ),
}


class LazyCommands(dict):
    """The commands of a click group. A string "module:attribute" is replaced by the command it names when it is read."""

    def __getitem__(self, name):
        command = super().__getitem__(name)
        if isinstance(command, str):
            module, attribute = command.split(":")
            command = getattr(importlib.import_module(module), attribute)
            self[name] = command
        return command

    def get(self, name, default=None):
        return self[name] if name in self else default

    def values(self):
        return [self[name] for name in self]

    def items(self):
        return [(name, self[name]) for name in self]


class LazyGroup(click.Group):
    """A click group that lists its commands without importing them."""

    def format_commands(self, ctx, formatter):
        names = self.list_commands(ctx)
        limit = formatter.width - 6 - max(len(name) for name in names)
        rows = []
        for name in names:
            # A command added with add_command is not in the table, and is loaded already
            command = click.Command(name, help=COMMANDS[name][1]) if name in COMMANDS else self.commands[name]
            if not command.hidden:
                rows.append((name, command.get_short_help_str(limit)))
        with formatter.section("Commands"):
            formatter.write_dl(rows)


title = r"""[dodger_blue1]
    ____             __        __  ______      ________
   / __ \____  _____/ /_____  / /_/ ____/___  / __/ __/__  ____ _
  / /_/ / __ \/ ___/ //_/ _ \/ __/ /   / __ \/ /_/ /_/ _ \/ __ `/
 / ____/ /_/ / /__/ ,< /  __/ /_/ /___/ /_/ / __/ __/  __/ /_/ /
/_/    \____/\___/_/|_|\___/\__/\____/\____/_/ /_/  \___/\__,_/

"""


@click.group(
    cls=LazyGroup,
    commands=LazyCommands({name: target for name, (target, _) in COMMANDS.items()}),
    invoke_without_command=True,
)
@click.pass_context
@click.option(
    "-v", "--version", is_flag=True, default=False, help="Print PocketCoffea package version"
)
def cli(ctx, version):
    print(title)

    if ctx.invoked_subcommand is None:
        print(f"Running PocketCoffea version {pocket_coffea.__version__}")
        print("- Documentation page:  https://pocketcoffea.readthedocs.io/")
        print("- Repository:          https://github.com/PocketCoffea/PocketCoffea")
        print("\nRun with [italic]--help[/] option for the list of available commands ")
    if version:
        print(f"PocketCoffea version: {pocket_coffea.__version__}")
    pass


if __name__ == "__main__":
    cli()
