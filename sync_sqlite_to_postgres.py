"""
SQLite -> PostgreSQL incremental data synchronizer

- Discovers all user tables in the SQLite database.
- Matches tables by exact name in PostgreSQL.
- Inserts rows that are not already present (ON CONFLICT DO NOTHING).
- Does NOT update or delete existing PostgreSQL rows.
- Orders tables by SQLite foreign-key dependencies where possible.
- Reports missing tables/columns and row-level errors.
"""

import os
import sqlite3
from datetime import datetime, date, timezone
from pathlib import Path

import psycopg
from psycopg import sql
from dotenv import load_dotenv


# ============================================================
# CONFIGURATION
# ============================================================

SQLITE_DB = r"E:\intrenship2712\db\custom.db"
PG_SCHEMA = "public"

# False = only insert missing rows; existing PostgreSQL rows stay unchanged.
# Keep this False for your first synchronization.
UPDATE_EXISTING_ROWS = False

# If True, a table with row errors is still committed for its successful rows.
# If False, a table with any row error is rolled back completely.
KEEP_SUCCESSFUL_ROWS_IN_TABLE = True

load_dotenv()
DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL not found. Check the .env file.")

if not Path(SQLITE_DB).is_file():
    raise FileNotFoundError(f"SQLite database not found: {SQLITE_DB}")


# ============================================================
# VALUE CONVERSION
# ============================================================

DATE_FORMATS = (
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d",
    "%d/%m/%Y %H:%M:%S",
    "%d/%m/%Y",
    "%d-%m-%Y %H:%M:%S",
    "%d-%m-%Y",
    "%m/%d/%Y",
)


def parse_datetime(value, column_name):
    if isinstance(value, datetime):
        return value

    if isinstance(value, (int, float)):
        # JavaScript Date.now() timestamps are normally 13-digit milliseconds.
        seconds = value / 1000 if abs(value) >= 100_000_000_000 else value
        return datetime.fromtimestamp(seconds, tz=timezone.utc).replace(tzinfo=None)

    raw = str(value).strip()
    if not raw:
        return None

    try:
        result = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if result.tzinfo is not None:
            result = result.astimezone(timezone.utc).replace(tzinfo=None)
        return result
    except ValueError:
        pass

    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(raw, fmt)
        except ValueError:
            continue

    raise ValueError(f"Unrecognized date in {column_name}: {raw!r}")


def convert_value(value, pg_type, column_name):
    if value is None:
        return None

    if pg_type == "boolean":
        if isinstance(value, str):
            v = value.strip().lower()
            if v in ("true", "1", "yes", "y"):
                return True
            if v in ("false", "0", "no", "n", ""):
                return False
            raise ValueError(f"Cannot convert {value!r} to Boolean")
        return bool(value)

    if pg_type in ("timestamp without time zone", "timestamp with time zone"):
        result = parse_datetime(value, column_name)
        if result is None:
            return None
        if pg_type == "timestamp with time zone" and result.tzinfo is None:
            result = result.replace(tzinfo=timezone.utc)
        if pg_type == "timestamp without time zone" and result.tzinfo is not None:
            result = result.astimezone(timezone.utc).replace(tzinfo=None)
        return result

    if pg_type == "date":
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        raw = str(value).strip()
        if not raw:
            return None
        for fmt in DATE_FORMATS:
            try:
                return datetime.strptime(raw, fmt).date()
            except ValueError:
                continue
        # Also accept ISO date strings with a time portion.
        try:
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).date()
        except ValueError as exc:
            raise ValueError(f"Cannot convert {value!r} to date") from exc

    return value


# ============================================================
# SQLITE / POSTGRESQL METADATA
# ============================================================

def get_sqlite_tables(conn):
    rows = conn.execute("""
        SELECT name
        FROM sqlite_master
        WHERE type = 'table'
          AND name NOT LIKE 'sqlite_%'
        ORDER BY name
    """).fetchall()
    return [r[0] for r in rows]


def get_sqlite_columns(conn, table):
    rows = conn.execute(
        f'PRAGMA table_info("{table.replace(chr(34), chr(34)*2)}")'
    ).fetchall()

    # PRAGMA table_info: cid, name, type, notnull, dflt_value, pk
    columns = [r[1] for r in rows]
    pk = [r[1] for r in sorted(rows, key=lambda x: x[5]) if r[5] > 0]
    return columns, pk


def get_sqlite_foreign_keys(conn, table):
    safe_table = table.replace('"', '""')
    rows = conn.execute(f'PRAGMA foreign_key_list("{safe_table}")').fetchall()
    # PRAGMA FK: id, seq, table, from, to, ...
    return [r[2] for r in rows if r[2]]


def get_postgres_tables(cur, schema):
    cur.execute("""
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = %s
          AND table_type = 'BASE TABLE'
    """, (schema,))
    return {r[0] for r in cur.fetchall()}


def get_postgres_columns(cur, schema, table):
    cur.execute("""
        SELECT column_name, data_type, is_nullable,
               column_default, is_identity, is_generated
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
    """, (schema, table))
    return {
        r[0]: {
            "type": r[1],
            "nullable": r[2] == "YES",
            "default": r[3],
            "identity": r[4],
            "generated": r[5],
        }
        for r in cur.fetchall()
    }


def order_by_foreign_keys(conn, tables):
    """Return parent tables before child tables; append cyclic tables last."""
    table_set = set(tables)
    dependencies = {t: set() for t in tables}

    for child in tables:
        for parent in get_sqlite_foreign_keys(conn, child):
            if parent in table_set and parent != child:
                dependencies[child].add(parent)

    ordered = []
    remaining = set(tables)

    while remaining:
        ready = sorted(t for t in remaining if not (dependencies[t] & remaining))
        if not ready:
            # A circular FK dependency exists. Try these tables after all
            # non-cyclic tables; PostgreSQL may accept them if constraints allow.
            print("WARNING: Circular table dependencies detected:", sorted(remaining))
            ordered.extend(sorted(remaining))
            break
        ordered.extend(ready)
        remaining.difference_update(ready)

    return ordered


# ============================================================
# SYNCHRONIZATION
# ============================================================

def sync_table(sqlite_conn, pg_cur, table):
    source_columns, source_pk = get_sqlite_columns(sqlite_conn, table)
    target_meta = get_postgres_columns(pg_cur, PG_SCHEMA, table)

    if not target_meta:
        return {"status": "missing_target_table"}

    if not source_pk:
        return {
            "status": "skipped_no_primary_key",
            "message": "SQLite table has no primary key; skipped to avoid duplicate inserts.",
        }

    missing_pk = [c for c in source_pk if c not in target_meta]
    if missing_pk:
        return {
            "status": "skipped_missing_primary_key_columns",
            "message": f"PostgreSQL is missing primary-key columns: {missing_pk}",
        }

    insert_columns = [
        c for c in source_columns
        if c in target_meta and target_meta[c]["generated"] == "NEVER"
    ]

    missing_source_columns = [c for c in source_columns if c not in target_meta]
    if missing_source_columns:
        print(f"  INFO: SQLite-only columns not copied: {missing_source_columns}")

    # Ensure the SQLite primary key is included in the transfer.
    if any(c not in insert_columns for c in source_pk):
        return {
            "status": "skipped_primary_key_not_insertable",
            "message": "One or more primary-key columns cannot be inserted.",
        }

    # Check PostgreSQL-only required columns that have no default/identity.
    required_unmapped = [
        name for name, meta in target_meta.items()
        if name not in source_columns
        and not meta["nullable"]
        and meta["default"] is None
        and meta["identity"] == "NO"
        and meta["generated"] == "NEVER"
    ]
    if required_unmapped:
        return {
            "status": "skipped_required_target_columns",
            "message": (
                "PostgreSQL has required columns absent from SQLite: "
                f"{required_unmapped}"
            ),
        }

    rows = sqlite_conn.execute(
        f'SELECT * FROM "{table.replace(chr(34), chr(34)*2)}"'
    ).fetchall()
    source_count = len(rows)

    if source_count == 0:
        return {"status": "ok", "source": 0, "inserted": 0, "skipped": 0, "errors": 0}

    placeholders = sql.SQL(", ").join(sql.Placeholder() for _ in insert_columns)
    col_sql = sql.SQL(", ").join(sql.Identifier(c) for c in insert_columns)
    table_sql = sql.SQL("{}.{}").format(
        sql.Identifier(PG_SCHEMA), sql.Identifier(table)
    )

    identity_always = any(
        target_meta[c]["identity"] == "ALWAYS" for c in insert_columns
    )
    overriding = sql.SQL(" OVERRIDING SYSTEM VALUE") if identity_always else sql.SQL("")

    if UPDATE_EXISTING_ROWS:
        # Updates only columns that are not part of the primary key.
        update_columns = [c for c in insert_columns if c not in source_pk]
        if update_columns:
            conflict_target = sql.SQL(", ").join(sql.Identifier(c) for c in source_pk)
            assignments = sql.SQL(", ").join(
                sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c))
                for c in update_columns
            )
            conflict_sql = sql.SQL(" ON CONFLICT ({}) DO UPDATE SET {}").format(
                conflict_target, assignments
            )
        else:
            conflict_sql = sql.SQL(" ON CONFLICT DO NOTHING")
    else:
        conflict_sql = sql.SQL(" ON CONFLICT DO NOTHING")

    insert_query = (
        sql.SQL("INSERT INTO {} ({}){} VALUES ({}){}")
        .format(table_sql, col_sql, overriding, placeholders, conflict_sql)
    )

    inserted = 0
    errors = 0
    error_samples = []

    savepoint = "sync_row_sp"
    for row_number, row in enumerate(rows, start=1):
        values = []
        row_dict = dict(row)

        pg_cur.execute(sql.SQL("SAVEPOINT {}").format(sql.Identifier(savepoint)))
        try:
            for col in insert_columns:
                values.append(convert_value(
                    row_dict[col], target_meta[col]["type"], col
                ))

            pg_cur.execute(insert_query, tuple(values))
            if pg_cur.rowcount == 1:
                inserted += 1
            pg_cur.execute(sql.SQL("RELEASE SAVEPOINT {}").format(sql.Identifier(savepoint)))

        except Exception as exc:
            errors += 1
            try:
                pg_cur.execute(sql.SQL("ROLLBACK TO SAVEPOINT {}").format(sql.Identifier(savepoint)))
                pg_cur.execute(sql.SQL("RELEASE SAVEPOINT {}").format(sql.Identifier(savepoint)))
            except Exception:
                raise

            if len(error_samples) < 5:
                key_value = {k: row_dict.get(k) for k in source_pk}
                error_samples.append(
                    f"row {row_number}, key={key_value}: {type(exc).__name__}: {exc}"
                )

            if not KEEP_SUCCESSFUL_ROWS_IN_TABLE:
                raise RuntimeError(
                    f"Table {table} failed at row {row_number}; "
                    "table transaction should be rolled back."
                ) from exc

    skipped = source_count - inserted - errors

    # Reset PostgreSQL serial/identity sequences after importing explicit IDs.
    for col, meta in target_meta.items():
        is_sequence_column = (
            meta["identity"] in ("ALWAYS", "BY DEFAULT")
            or (meta["default"] and "nextval(" in meta["default"])
        )
        if col not in insert_columns or not is_sequence_column:
            continue

        qualified_table = f'"{PG_SCHEMA}"."{table}"'
        pg_cur.execute("SELECT pg_get_serial_sequence(%s, %s)", (qualified_table, col))
        seq = pg_cur.fetchone()[0]
        if seq:
            pg_cur.execute(
                sql.SQL("SELECT MAX({}) FROM {}").format(
                    sql.Identifier(col), table_sql
                )
            )
            max_value = pg_cur.fetchone()[0]
            if max_value is None:
                pg_cur.execute("SELECT setval(%s, 1, false)", (seq,))
            else:
                pg_cur.execute("SELECT setval(%s, %s, true)", (seq, max_value))

    return {
        "status": "ok",
        "source": source_count,
        "inserted": inserted,
        "skipped": skipped,
        "errors": errors,
        "error_samples": error_samples,
    }


def main():
    print("=" * 72)
    print("FULL SQLITE -> POSTGRESQL INCREMENTAL SYNCHRONIZATION")
    print("=" * 72)
    print(f"SQLite source: {SQLITE_DB}")
    print(f"PostgreSQL schema: {PG_SCHEMA}")
    print(f"Update existing records: {UPDATE_EXISTING_ROWS}")
    print("Existing PostgreSQL rows will not be deleted.")

    sqlite_conn = sqlite3.connect(SQLITE_DB)
    sqlite_conn.row_factory = sqlite3.Row

    summary = {
        "tables_found": 0,
        "tables_synced": 0,
        "source_rows": 0,
        "inserted": 0,
        "skipped": 0,
        "row_errors": 0,
    }

    try:
        source_tables = get_sqlite_tables(sqlite_conn)
        summary["tables_found"] = len(source_tables)

        print(f"\nSQLite tables discovered: {len(source_tables)}")
        for t in source_tables:
            print(f"  - {t}")

        with psycopg.connect(DATABASE_URL) as pg_conn:
            with pg_conn.cursor() as pg_cur:
                target_tables = get_postgres_tables(pg_cur, PG_SCHEMA)

                matched = [t for t in source_tables if t in target_tables]
                missing = [t for t in source_tables if t not in target_tables]

                print(f"\nMatching PostgreSQL tables: {len(matched)}")
                print(f"SQLite tables absent in PostgreSQL: {len(missing)}")
                for t in missing:
                    print(f"  MISSING TARGET TABLE: {t}")

                ordered_tables = order_by_foreign_keys(sqlite_conn, matched)

                print("\nStarting synchronization...")
                for index, table in enumerate(ordered_tables, start=1):
                    print("\n" + "-" * 65)
                    print(f"[{index}/{len(ordered_tables)}] TABLE: {table}")
                    print("-" * 65)

                    try:
                        result = sync_table(sqlite_conn, pg_cur, table)

                        if result["status"] == "ok":
                            summary["tables_synced"] += 1
                            summary["source_rows"] += result["source"]
                            summary["inserted"] += result["inserted"]
                            summary["skipped"] += result["skipped"]
                            summary["row_errors"] += result["errors"]

                            print(f"SQLite records : {result['source']}")
                            print(f"Inserted       : {result['inserted']}")
                            print(f"Already present: {result['skipped']}")
                            print(f"Row errors     : {result['errors']}")

                            for message in result.get("error_samples", []):
                                print("  ERROR:", message)
                        else:
                            print("TABLE SKIPPED:", result["status"])
                            print(result.get("message", ""))

                    except Exception as exc:
                        print(f"TABLE FAILED: {table}: {type(exc).__name__}: {exc}")
                        raise

                pg_conn.commit()

        print("\n" + "=" * 72)
        print("SYNCHRONIZATION FINISHED")
        print("=" * 72)
        print(f"SQLite tables discovered : {summary['tables_found']}")
        print(f"Tables successfully read : {summary['tables_synced']}")
        print(f"Source rows processed    : {summary['source_rows']}")
        print(f"New rows inserted        : {summary['inserted']}")
        print(f"Rows already present     : {summary['skipped']}")
        print(f"Row errors               : {summary['row_errors']}")
        print("\nNote: Missing target tables and skipped tables need schema review.")

    except Exception:
        print("\nSynchronization stopped. PostgreSQL changes in this run are rolled back.")
        raise
    finally:
        sqlite_conn.close()


if __name__ == "__main__":
    main()
