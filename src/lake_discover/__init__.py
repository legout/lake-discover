"""Read-only dataset discovery: scan one root, find candidates, inspect selected Parquet sources, export Ossie drafts.

Python receives and returns plain dictionaries and writes nothing; the CLI
(:func:`main`, ``lake-discover``) reads and writes local documents.
"""

from lake_discover.cli import main
from lake_discover.duckdb_export import export_sql
from lake_discover.inspection import inspect
from lake_discover.inventory import find, scan
from lake_discover.ossie import export_ossie

__all__ = ["scan", "find", "inspect", "export_ossie", "export_sql", "main"]
