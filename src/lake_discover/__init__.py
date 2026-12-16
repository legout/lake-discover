"""Read-only dataset discovery: scan one root, inspect selected Parquet sources, export Ossie drafts.

Python receives and returns plain dictionaries and writes nothing; the CLI
(:func:`main`, ``lake-discover``) reads and writes local documents.
"""

from lake_discover.cli import main
from lake_discover.inspection import inspect
from lake_discover.inventory import scan
from lake_discover.ossie import export_ossie

__all__ = ["scan", "inspect", "export_ossie", "main"]
