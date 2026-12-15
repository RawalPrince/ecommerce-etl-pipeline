import csv
from pathlib import Path

from database import get_engine


REPORT_DIR = (
    Path(__file__).resolve().parents[1]
    / "logs"
    / "day9"
)


def analyze_storage():
    engine = get_engine()

    query = """
        SELECT
            n.nspname AS schema_name,
            c.relname AS relation_name,
            CASE c.relkind
                WHEN 'm' THEN 'MATERIALIZED VIEW'
                WHEN 'p' THEN 'PARTITIONED TABLE'
                ELSE 'TABLE'
            END AS relation_type,
            pg_relation_size(c.oid) AS heap_bytes,
            pg_indexes_size(c.oid) AS index_bytes,
            pg_total_relation_size(c.oid)
                AS total_bytes,
            pg_size_pretty(
                pg_total_relation_size(c.oid)
            ) AS total_size
        FROM pg_class c
        JOIN pg_namespace n
            ON n.oid = c.relnamespace
        WHERE n.nspname IN (
            'staging',
            'warehouse',
            'incremental',
            'audit',
            'performance'
        )
          AND c.relkind IN ('r', 'm', 'p')
        ORDER BY total_bytes DESC
    """

    try:
        with engine.connect() as connection:
            result = connection.exec_driver_sql(
                query
            )

            rows = [
                dict(row)
                for row in result.mappings()
            ]

            database_size = (
                connection.exec_driver_sql(
                    """
                    SELECT pg_size_pretty(
                        pg_database_size(
                            current_database()
                        )
                    )
                    """
                ).scalar_one()
            )

        REPORT_DIR.mkdir(
            parents=True,
            exist_ok=True,
        )

        with (
            REPORT_DIR / "storage_report.csv"
        ).open("w", newline="") as file:

            writer = csv.DictWriter(
                file,
                fieldnames=list(rows[0]),
            )

            writer.writeheader()
            writer.writerows(rows)

        print("\n===== DATABASE STORAGE =====")
        print("Database size:", database_size)

        totals = {}

        for row in rows:
            schema = row["schema_name"]

            totals[schema] = (
                totals.get(schema, 0)
                + row["total_bytes"]
            )

        for schema, size in sorted(
            totals.items()
        ):
            print(
                f"{schema:15} | "
                f"{size / 1024**2:.2f} MiB"
            )

        print("\n===== TOP 10 LARGEST RELATIONS =====")

        for row in rows[:10]:
            print(
                f'{row["schema_name"]}.'
                f'{row["relation_name"]} | '
                f'{row["total_size"]}'
            )

        return rows

    finally:
        engine.dispose()


if __name__ == "__main__":
    analyze_storage()
