"""Command line options that several commands share."""

import typer

REFERENCES_OPTION = typer.Option(
    None,
    envvar="BEDBOSS_REFERENCES",
    exists=True,
    file_okay=False,
    help="Folder made by `bedboss fill-stats prep`. Without it, or in lite mode, "
    "GC content, TSS distance and genomic partitions are left out.",
)
