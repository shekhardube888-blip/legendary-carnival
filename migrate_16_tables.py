
import sqlite3
import os
from datetime import datetime, date, timezone
from dotenv import load_dotenv
import psycopg
from psycopg import sql

# =====================================================
# CONFIGURATION
# =====================================================

SQLITE_DB = r"E:\intrenship2712\db\custom.db"
PG_SCHEMA = "public"

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL not found in .env")

if not os.path.exists(SQLITE_DB):
    raise FileNotFoundError(
        f"SQLite database not found: {SQLITE_DB}"
    )

# Parent tables first
TABLES = [
    "DurationMaster",
    "InternshipWeeklyTask",
    "CollegeInternshipDuration",
    "CustomPage",
    "InternshipEvaluation",
    "InternshipSubmission",
    "Notification",
    "PdfTemplate",
    "PdfDocument",
    "PdfProject",
    "ProjectReport",
    "ProjectReportReview",
    "ProjectStageProgress",
    "ProjectWeeklyTask",
    "QuestionBankItem",
    "RegistrationWeekPlan",
]

# =====================================================
# DATE CONVERSION
# =====================================================

DATE_FORMATS = [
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
]


def parse_datetime(value, column):
    if isinstance(value, datetime):
        return value

    # Handle Unix timestamps
    if isinstance(value, (int, float)):
        # SQLite stores JavaScript timestamps in milliseconds
        if abs(value) >= 100_000_000_000:
            return datetime.fromtimestamp(
                value / 1000,
                tz=timezone.utc
            ).replace(tzinfo=None)

        # Unix timestamp in seconds
        return datetime.fromtimestamp(
            value,
            tz=timezone.utc
        ).replace(tzinfo=None)

    raw = str(value).strip()

    if not raw:
        return None

    # Standard ISO format
    try:
        return datetime.fromisoformat(
            raw.replace("Z", "+00:00")
        )
    except ValueError:
        pass

    formats = [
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
    ]

    for fmt in formats:
        try:
            return datetime.strptime(raw, fmt)
        except ValueError:
            continue

    raise ValueError(
        f"Unrecognized date format in {column}: {raw!r}"
    )


def convert_value(value, pg_type, column):
    if value is None:
        return None

    # Boolean conversion
    if pg_type == "boolean":
        if isinstance(value, str):
            normalized = value.strip().lower()

            if normalized in ("true", "1", "yes"):
                return True

            if normalized in ("false", "0", "no"):
                return False

            raise ValueError(
                f"Invalid Boolean value: {value!r}"
            )

        return bool(value)

    # PostgreSQL timestamps
    if pg_type in (
        "timestamp without time zone",
        "timestamp with time zone"
    ):
        result = parse_datetime(value, column)

        if result is None:
            return None

        if pg_type == "timestamp without time zone":
            if result.tzinfo is not None:
                result = result.astimezone(
                    timezone.utc
                ).replace(tzinfo=None)

        return result

    # PostgreSQL date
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
                return datetime.strptime(
                    raw, fmt
                ).date()
            except ValueError:
                continue

        raise ValueError(
            f"Invalid date value: {raw!r}"
        )

    # Other fields remain unchanged
    return value


# =====================================================
# MIGRATION
# =====================================================

def migrate():

    sqlite_conn = sqlite3.connect(SQLITE_DB)
    sqlite_conn.row_factory = sqlite3.Row

    print("=" * 60)
    print("SQLITE TO POSTGRESQL DATA MIGRATION")
    print("=" * 60)

    total_source = 0
    total_inserted = 0
    total_skipped = 0

    try:

        print("\nConnecting to PostgreSQL...")

        with psycopg.connect(DATABASE_URL) as pg_conn:

            with pg_conn.cursor() as pg_cursor:

                for table in TABLES:

                    print("\n" + "-" * 50)
                    print(f"MIGRATING TABLE: {table}")
                    print("-" * 50)

                    # Check SQLite source table
                    source_info = sqlite_conn.execute(
                        f'PRAGMA table_info("{table}")'
                    ).fetchall()

                    if not source_info:
                        raise RuntimeError(
                            f"SQLite table missing: {table}"
                        )

                    source_columns = [
                        row["name"]
                        for row in source_info
                    ]

                    # Check PostgreSQL target table
                    pg_cursor.execute("""
                        SELECT column_name, data_type
                        FROM information_schema.columns
                        WHERE table_schema = %s
                        AND table_name = %s
                        ORDER BY ordinal_position
                    """, (PG_SCHEMA, table))

                    target_info = pg_cursor.fetchall()

                    if not target_info:
                        raise RuntimeError(
                            f"PostgreSQL table missing: {table}"
                        )

                    target_types = {
                        name: dtype
                        for name, dtype in target_info
                    }

                    missing = [
                        col for col in source_columns
                        if col not in target_types
                    ]

                    if missing:
                        raise RuntimeError(
                            f"{table}: Missing target columns: "
                            f"{missing}"
                        )

                    # Read source records
                    rows = sqlite_conn.execute(
                        f'SELECT * FROM "{table}"'
                    ).fetchall()

                    source_count = len(rows)
                    total_source += source_count

                    print(
                        f"SQLite source records: {source_count}"
                    )

                    if not rows:
                        print("No records to migrate.")
                        continue

                    # Prepare INSERT statement
                    insert_query = sql.SQL("""
                        INSERT INTO {}.{} ({})
                        VALUES ({})
                        ON CONFLICT DO NOTHING
                    """).format(
                        sql.Identifier(PG_SCHEMA),
                        sql.Identifier(table),

                        sql.SQL(", ").join(
                            sql.Identifier(c)
                            for c in source_columns
                        ),

                        sql.SQL(", ").join(
                            sql.Placeholder()
                            for _ in source_columns
                        )
                    )

                    inserted_before = pg_cursor.rowcount

                    inserted_count = 0

                    # Convert and insert each record
                    for row in rows:

                        values = []

                        row_id = (
                            row["id"]
                            if "id" in row.keys()
                            else "Unknown"
                        )

                        for col in source_columns:

                            original_value = row[col]

                            try:

                                converted_value = convert_value(
                                    original_value,
                                    target_types[col],
                                    col
                                )

                            except Exception as e:

                                raise ValueError(
                                    f"\nDATA CONVERSION ERROR\n"
                                    f"Table: {table}\n"
                                    f"Row ID: {row_id}\n"
                                    f"Column: {col}\n"
                                    f"Value: {original_value!r}\n"
                                    f"Reason: {e}"
                                ) from e

                            values.append(converted_value)

                        try:

                            pg_cursor.execute(
                                insert_query,
                                tuple(values)
                            )

                            if pg_cursor.rowcount == 1:
                                inserted_count += 1

                        except Exception as e:

                            raise RuntimeError(
                                f"\nPOSTGRES INSERT ERROR\n"
                                f"Table: {table}\n"
                                f"Row ID: {row_id}\n"
                                f"Error: {e}"
                            ) from e

                    skipped_count = (
                        source_count - inserted_count
                    )

                    total_inserted += inserted_count
                    total_skipped += skipped_count

                    # Target count
                    pg_cursor.execute(
                        sql.SQL(
                            "SELECT COUNT(*) FROM {}.{}"
                        ).format(
                            sql.Identifier(PG_SCHEMA),
                            sql.Identifier(table)
                        )
                    )

                    target_count = pg_cursor.fetchone()[0]

                    print(f"Inserted: {inserted_count}")
                    print(f"Skipped: {skipped_count}")
                    print(f"PostgreSQL total records: {target_count}")

            # Commit after all 16 tables succeed
            pg_conn.commit()

        print("\n" + "=" * 60)
        print("MIGRATION COMPLETED SUCCESSFULLY")
        print("=" * 60)

        print(f"Total SQLite records: {total_source}")
        print(f"New records inserted: {total_inserted}")
        print(f"Records skipped: {total_skipped}")

    except Exception:

        print("\n" + "=" * 60)
        print("MIGRATION FAILED")
        print("PostgreSQL transaction rolled back.")
        print("=" * 60)

        raise

    finally:
        sqlite_conn.close()


if __name__ == "__main__":
    migrate()
