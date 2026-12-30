"""Shared GeoPackage packaging helpers with atomic replacement, attributes, and metadata."""

from __future__ import annotations

import contextlib
import json
import shutil
import sqlite3
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import TracebackType
from typing import Any

import terrio

from pipeline_common import DEFAULT_REPO, open_duckdb, parse_utc_timestamp


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _gpkg_timestamp(timestamp: datetime) -> str:
    utc = timestamp.astimezone(timezone.utc)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _create_indexes(
    gcon: sqlite3.Connection,
    table_name: str,
    index_columns: Sequence[str],
) -> None:
    for col in index_columns:
        gcon.execute(
            f"CREATE INDEX IF NOT EXISTS {_quote_ident(f'idx_{table_name}_{col}')} "
            f"ON {_quote_ident(table_name)} ({_quote_ident(col)})"
        )


def _sqlite_type(duckdb_type: str) -> str:
    base = duckdb_type.split("(", 1)[0].upper()
    if base in {"DOUBLE", "FLOAT", "REAL", "DECIMAL"}:
        return "REAL"
    if base in {
        "BIGINT",
        "INTEGER",
        "SMALLINT",
        "TINYINT",
        "HUGEINT",
        "UBIGINT",
        "UINTEGER",
        "USMALLINT",
        "UTINYINT",
        "BOOLEAN",
    }:
        return "INTEGER"
    if base == "BLOB":
        return "BLOB"
    return "TEXT"


def _read_parquet_rows(
    parquet_path: Path,
) -> tuple[list[tuple[str, str]], list[tuple[Any, ...]]]:
    with contextlib.closing(open_duckdb()) as con:
        columns = [
            (str(row[0]), str(row[1]))
            for row in con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')"
            ).fetchall()
        ]
        rows = con.execute(f"SELECT * FROM read_parquet('{parquet_path}')").fetchall()
    normalized_rows = [
        tuple(float(value) if isinstance(value, Decimal) else value for value in row)
        for row in rows
    ]
    return columns, normalized_rows


class GeoPackageBuilder:
    """Build or update a GeoPackage in a temporary sibling and replace it on success."""

    def __init__(
        self,
        path: Path,
        *,
        preserve_existing: bool = False,
        built_at: datetime | str | None = None,
    ) -> None:
        self.path = path
        self.preserve_existing = preserve_existing
        self.built_at = parse_utc_timestamp(built_at)
        self._timestamp = _gpkg_timestamp(self.built_at)
        self._tmp_path = path.with_suffix(".tmp.gpkg")
        self._has_layers = False

    def __enter__(self) -> GeoPackageBuilder:
        if self.preserve_existing:
            if not self.path.exists():
                raise FileNotFoundError(f"Missing GeoPackage: {self.path}")
            shutil.copy2(self.path, self._tmp_path)
            self._has_layers = True
        else:
            self._tmp_path.parent.mkdir(parents=True, exist_ok=True)
            self._tmp_path.unlink(missing_ok=True)
            self._has_layers = False
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is None:
            self._tmp_path.replace(self.path)
        else:
            self._tmp_path.unlink(missing_ok=True)

    def add_layer(
        self,
        parquet_path: Path,
        layer_name: str,
        *,
        geometry_type: str | None = None,
    ) -> None:
        kwargs: dict[str, Any] = {"nln": layer_name}
        if geometry_type is not None:
            kwargs["nlt"] = geometry_type
        if self._has_layers:
            kwargs["append"] = True
        terrio.convert(str(parquet_path), str(self._tmp_path), **kwargs)
        with contextlib.closing(sqlite3.connect(self._tmp_path)) as gcon:
            gcon.execute(
                "UPDATE gpkg_contents SET last_change = ? WHERE table_name = ?",
                (self._timestamp, layer_name),
            )
            gcon.commit()
        self._has_layers = True

    def add_attributes(
        self,
        parquet_path: Path,
        table_name: str,
        *,
        index_columns: Sequence[str],
    ) -> str:
        """Register a non-spatial Parquet table as an OGC attributes table."""
        if not self._tmp_path.exists():
            raise FileNotFoundError(f"Missing GeoPackage: {self.path}")

        try:
            terrio.convert(
                str(parquet_path),
                str(self._tmp_path),
                nln=table_name,
                nlt="NONE",
                overwrite=True,
            )
            with contextlib.closing(sqlite3.connect(self._tmp_path)) as gcon:
                row = gcon.execute(
                    "SELECT data_type FROM gpkg_contents WHERE table_name = ?",
                    [table_name],
                ).fetchone()
                if row and row[0] == "attributes":
                    _create_indexes(gcon, table_name, index_columns)
                    gcon.execute(
                        "UPDATE gpkg_contents SET last_change = ? WHERE table_name = ?",
                        (self._timestamp, table_name),
                    )
                    gcon.commit()
                    return "terrio"
        except terrio.TerrioError, OSError:
            pass

        columns, rows = _read_parquet_rows(parquet_path)
        column_defs = ", ".join(
            f"{_quote_ident(name)} {_sqlite_type(typ)}" for name, typ in columns
        )
        fid_def = "fid INTEGER PRIMARY KEY AUTOINCREMENT"
        with contextlib.closing(sqlite3.connect(self._tmp_path)) as gcon:
            gcon.execute(f"DROP TABLE IF EXISTS {_quote_ident(table_name)}")
            body = f"{fid_def}, {column_defs}" if column_defs else fid_def
            gcon.execute(f"CREATE TABLE {_quote_ident(table_name)} ({body})")
            if columns:
                col_list = ", ".join(_quote_ident(name) for name, _ in columns)
                placeholders = ", ".join("?" for _ in columns)
                gcon.executemany(
                    f"INSERT INTO {_quote_ident(table_name)} ({col_list}) VALUES ({placeholders})",
                    rows,
                )
            gcon.execute(
                """
                INSERT OR REPLACE INTO gpkg_contents (
                    table_name, data_type, identifier, description, last_change,
                    min_x, min_y, max_x, max_y, srs_id
                ) VALUES (?, 'attributes', ?, '', ?, NULL, NULL, NULL, NULL, 0)
                """,
                (table_name, table_name, self._timestamp),
            )
            _create_indexes(gcon, table_name, index_columns)
            gcon.commit()
        return "sqlite3"

    def row_count(self, table_name: str) -> int:
        """Return the row count for a table in the temporary package."""
        return table_row_count(self._tmp_path, table_name)

    def set_contents(self, table_name: str, *, identifier: str, description: str) -> None:
        with contextlib.closing(sqlite3.connect(self._tmp_path)) as gcon:
            gcon.execute(
                "UPDATE gpkg_contents SET identifier = ?, description = ?, last_change = ? "
                "WHERE table_name = ?",
                (identifier, description, self._timestamp, table_name),
            )
            gcon.commit()

    def set_metadata(self, metadata: Mapping[str, Any]) -> None:
        metadata_doc = json.dumps(dict(metadata), indent=2)
        with contextlib.closing(sqlite3.connect(self._tmp_path)) as gcon:
            gcon.execute("""
                CREATE TABLE IF NOT EXISTS gpkg_metadata (
                    id INTEGER CONSTRAINT m_pk PRIMARY KEY ASC NOT NULL,
                    md_scope TEXT NOT NULL DEFAULT 'dataset',
                    md_standard_uri TEXT NOT NULL,
                    mime_type TEXT NOT NULL DEFAULT 'text/xml',
                    metadata TEXT NOT NULL DEFAULT ''
                )
            """)
            gcon.execute("""
                CREATE TABLE IF NOT EXISTS gpkg_metadata_reference (
                    reference_scope TEXT NOT NULL,
                    table_name TEXT,
                    column_name TEXT,
                    row_id_value INTEGER,
                    timestamp DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
                    md_file_id INTEGER NOT NULL,
                    md_parent_id INTEGER,
                    CONSTRAINT crmr_mfi_fk FOREIGN KEY (md_file_id) REFERENCES gpkg_metadata(id),
                    CONSTRAINT crmr_mpi_fk FOREIGN KEY (md_parent_id) REFERENCES gpkg_metadata(id)
                )
            """)
            gcon.execute("DELETE FROM gpkg_extensions WHERE extension_name = 'gpkg_metadata'")
            gcon.executemany(
                """
                INSERT INTO gpkg_extensions (
                    table_name, column_name, extension_name, definition, scope
                ) VALUES (?, NULL, 'gpkg_metadata',
                          'http://www.geopackage.org/spec120/#extension_metadata', 'read-write')
                """,
                [("gpkg_metadata",), ("gpkg_metadata_reference",)],
            )
            gcon.execute("DELETE FROM gpkg_metadata_reference")
            gcon.execute("DELETE FROM gpkg_metadata")
            gcon.execute(
                """
                INSERT INTO gpkg_metadata (id, md_scope, md_standard_uri, mime_type, metadata)
                VALUES (1, 'dataset', ?, 'application/json', ?)
                """,
                (f"https://github.com/{DEFAULT_REPO}", metadata_doc),
            )
            gcon.execute(
                """
                INSERT INTO gpkg_metadata_reference (
                    reference_scope, table_name, column_name, row_id_value, timestamp,
                    md_file_id, md_parent_id
                ) VALUES ('geopackage', NULL, NULL, NULL, ?, 1, NULL)
                """,
                (self._timestamp,),
            )
            gcon.commit()


def has_attributes_table(gpkg_path: Path, table_name: str) -> bool:
    if not gpkg_path.exists():
        raise FileNotFoundError(f"Missing GeoPackage: {gpkg_path}")
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        row = gcon.execute(
            "SELECT data_type FROM gpkg_contents WHERE table_name = ?",
            [table_name],
        ).fetchone()
    return row is not None and row[0] == "attributes"


def table_row_count(gpkg_path: Path, table_name: str) -> int:
    if not gpkg_path.exists():
        raise FileNotFoundError(f"Missing GeoPackage: {gpkg_path}")
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        row = gcon.execute(f"SELECT COUNT(*) FROM {_quote_ident(table_name)}").fetchone()
    assert row is not None
    return int(row[0])
