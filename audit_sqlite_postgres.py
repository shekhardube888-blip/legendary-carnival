"""
Audit SQLite and PostgreSQL table structures.

Reads:
  SQLite: E:\\intrenship2712\\db\\custom.db
  PostgreSQL: DATABASE_URL from .env, schema public

Writes:
  schema_diff_report.txt
  missing_columns_generated.sql

This script DOES NOT modify either database.
Generated SQL adds missing columns as nullable columns only.
Review generated SQL before executing it.
"""

import os
import sqlite3
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg import sql

SQLITE_DB = r"E:\intrenship2712\db\custom.db"
PG_SCHEMA = "public"

BASE_DIR = Path(__file__).resolve().parent
REPORT_FILE = BASE_DIR / "schema_diff_report.txt"
SQL_FILE = BASE_DIR / "missing_columns_generated.sql"

load_dotenv(BASE_DIR / ".env")
DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL not found in project .env")

if not Path(SQLITE_DB).is_file():
    raise FileNotFoundError(f"SQLite database not found: {SQLITE_DB}")


def sqlite_tables(conn):
    return [
        r[0] for r in conn.execute("""
            SELECT name FROM sqlite_master
            WHERE type='table' AND name NOT LIKE 'sqlite_%'
            ORDER BY name
        """).fetchall()
    ]


def sqlite_columns(conn, table):
    safe = table.replace('"', '""')
    rows = conn.execute(f'PRAGMA table_info("{safe}")').fetchall()
    # cid, name, type, notnull, default, pk
    return {
        r[1]: {
            "declared_type": (r[2] or "").strip(),
            "notnull": bool(r[3]),
            "default": r[4],
            "pk": bool(r[5]),
        }
        for r in rows
    }


def postgres_tables(cur):
    cur.execute("""
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = %s AND table_type = 'BASE TABLE'
    """, (PG_SCHEMA,))
    return {r[0] for r in cur.fetchall()}


def postgres_columns(cur, table):
    cur.execute("""
        SELECT column_name, data_type, udt_name, is_nullable,
               column_default, character_maximum_length,
               numeric_precision, datetime_precision
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
    """, (PG_SCHEMA, table))
    return {
        r[0]: {
            "data_type": r[1],
            "udt_name": r[2],
            "nullable": r[3] == "YES",
            "default": r[4],
            "char_length": r[5],
            "numeric_precision": r[6],
            "datetime_precision": r[7],
        }
        for r in cur.fetchall()
    }


def infer_pg_type(sqlite_declared_type):
    t = sqlite_declared_type.upper()

    if "BOOL" in t:
        return "BOOLEAN"
    if "DATETIME" in t or "TIMESTAMP" in t:
        return "TIMESTAMP(3)"
    if t == "DATE" or t.startswith("DATE "):
        return "DATE"
    if "INT" in t:
        return "INTEGER"
    if any(x in t for x in ("CHAR", "CLOB", "TEXT", "STRING")):
        return "TEXT"
    if any(x in t for x in ("REAL", "FLOA", "DOUB")):
        return "DOUBLE PRECISION"
    if "BLOB" in t or "BINARY" in t:
        return "BYTEA"
    if any(x in t for x in ("NUMERIC", "DECIMAL")):
        return "NUMERIC"
    # SQLite columns with no declared type are safest as TEXT for review.
    return "TEXT"


def main():
    sqlite_conn = sqlite3.connect(SQLITE_DB)

    lines = []
    alter_statements = []
    missing_table_names = []
    total_missing_columns = 0
    type_differences = []

    try:
        source_tables = sqlite_tables(sqlite_conn)

        with psycopg.connect(DATABASE_URL) as pg_conn:
            with pg_conn.cursor() as cur:
                target_tables = postgres_tables(cur)

                lines.append("SQLITE -> POSTGRESQL SCHEMA AUDIT")
                lines.append("=" * 72)
                lines.append(f"SQLite tables: {len(source_tables)}")
                lines.append(f"PostgreSQL tables in {PG_SCHEMA}: {len(target_tables)}")
                lines.append("")

                for table in source_tables:
                    lines.append("-" * 72)
                    lines.append(f"TABLE: {table}")

                    if table not in target_tables:
                        missing_table_names.append(table)
                        lines.append("STATUS: TABLE MISSING IN POSTGRESQL")
                        continue

                    source_cols = sqlite_columns(sqlite_conn, table)
                    target_cols = postgres_columns(cur, table)

                    missing = [
                        c for c in source_cols
                        if c not in target_cols
                    ]

                    if not missing:
                        lines.append(
                            f"STATUS: All {len(source_cols)} SQLite columns "
                            "have matching PostgreSQL column names."
                        )
                    else:
                        lines.append(
                            f"MISSING COLUMNS IN POSTGRESQL: {len(missing)}"
                        )

                    for col in missing:
                        meta = source_cols[col]
                        pg_type = infer_pg_type(meta["declared_type"])
                        total_missing_columns += 1

                        lines.append(
                            f"  MISSING: {col} | SQLite type: "
                            f"{meta['declared_type'] or '(not declared)'} "
                            f"| Suggested PostgreSQL type: {pg_type}"
                        )

                        alter_statements.append(
                            sql.SQL(
                                "ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS {} {};"
                            ).format(
                                sql.Identifier(PG_SCHEMA),
                                sql.Identifier(table),
                                sql.Identifier(col),
                                sql.SQL(pg_type),
                            ).as_string(cur)
                        )

                    # Report likely type mismatches for same-named columns.
                    for col in source_cols:
                        if col not in target_cols:
                            continue
                        src_type = infer_pg_type(source_cols[col]["declared_type"])
                        dst_type = target_cols[col]["data_type"].upper()
                        compatible = (
                            (src_type == "INTEGER" and dst_type in ("INTEGER", "BIGINT", "SMALLINT"))
                            or (src_type == "TEXT" and dst_type in ("TEXT", "CHARACTER VARYING", "CHARACTER"))
                            or (src_type == "TIMESTAMP(3)" and dst_type.startswith("TIMESTAMP"))
                            or (src_type == "DOUBLE PRECISION" and dst_type in ("DOUBLE PRECISION", "REAL", "NUMERIC"))
                            or (src_type == "BOOLEAN" and dst_type == "BOOLEAN")
                            or (src_type == "DATE" and dst_type == "DATE")
                            or (src_type == "BYTEA" and dst_type == "BYTEA")
                            or (src_type == "NUMERIC" and dst_type in ("NUMERIC", "DECIMAL"))
                        )
                        if not compatible:
                            msg = (
                                f"{table}.{col}: SQLite declared "
                                f"{source_cols[col]['declared_type'] or '(not declared)'}; "
                                f"PostgreSQL type {target_cols[col]['data_type']}"
                            )
                            type_differences.append(msg)
                            lines.append("  TYPE REVIEW: " + msg)

                lines.append("")
                lines.append("=" * 72)
                lines.append("SUMMARY")
                lines.append(f"SQLite tables scanned: {len(source_tables)}")
                lines.append(f"Missing PostgreSQL tables: {len(missing_table_names)}")
                lines.append(f"Missing PostgreSQL columns: {total_missing_columns}")
                lines.append(f"Possible type differences: {len(type_differences)}")

                if missing_table_names:
                    lines.append("")
                    lines.append("MISSING TABLES:")
                    lines.extend("  " + t for t in missing_table_names)

                if type_differences:
                    lines.append("")
                    lines.append("TYPE DIFFERENCES TO REVIEW:")
                    lines.extend("  " + x for x in type_differences)

        REPORT_FILE.write_text("\n".join(lines), encoding="utf-8")

        sql_header = [
            "-- Generated by audit_sqlite_postgres.py",
            "-- Review every suggested type before execution.",
            "-- This script adds missing columns as nullable columns.",
            "-- It does not create missing tables or alter existing columns.",
            "BEGIN;",
            "",
        ]
        sql_footer = ["", "COMMIT;", ""]
        SQL_FILE.write_text(
            "\n".join(sql_header + alter_statements + sql_footer),
            encoding="utf-8"
        )

        print("\n".join(lines[-12:]))
        print("")
        print(f"Full report: {REPORT_FILE}")
        print(f"Suggested SQL: {SQL_FILE}")
        print("\nNo database changes were made.")

    finally:
        sqlite_conn.close()


if __name__ == "__main__":
    main()
