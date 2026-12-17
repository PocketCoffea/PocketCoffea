"""Save a figure in one or more file formats."""
from matplotlib.backend_bases import FigureCanvasBase


def parse_formats(formats):
    """Return the list of file formats in ``formats``: a comma-separated string ("png,pdf") or a
    list of formats. Repeated formats are kept once. Raise a ValueError if there is none, or if
    matplotlib cannot write one of them."""
    if isinstance(formats, str):
        formats = formats.split(",")
    formats = [f.strip().lower().lstrip(".") for f in formats]
    formats = list(dict.fromkeys(f for f in formats if f))
    supported = FigureCanvasBase.get_supported_filetypes()
    unknown = [f for f in formats if f not in supported]
    if unknown or not formats:
        raise ValueError(
            f"Unknown plot format: {', '.join(unknown) or '(empty)'}. Give one or more of "
            f"{', '.join(sorted(supported))}, separated by commas."
        )
    return formats


def check_formats_option(ctx, param, value):
    """click callback: report a wrong format before any input is read."""
    import click

    try:
        parse_formats(value)
    except ValueError as err:
        raise click.BadParameter(str(err)) from err
    return value


def save_figure(fig, path, formats, verbose=False, **kwargs):
    """Save ``fig`` to ``<path>.<format>`` for each of ``formats`` (see `parse_formats`), with the
    options ``kwargs`` of ``Figure.savefig``. Return the paths of the files."""
    saved = []
    for fmt in parse_formats(formats):
        saved.append(f"{path}.{fmt}")
        if verbose:
            print("Saving", saved[-1])
        fig.savefig(saved[-1], format=fmt, **kwargs)
    return saved
