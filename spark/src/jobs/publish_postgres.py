import math
import os
import time
from datetime import datetime
from pathlib import Path

import psycopg
from psycopg import sql
from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import date_format

from jobs.postgres_target import validate_postgres_target


PROJECT_ROOT = Path(__file__).resolve().parents[3]

LAKEHOUSE_ROOT = Path(
    os.getenv(
        "LAKEHOUSE_ROOT",
        str(PROJECT_ROOT / "data" / "lakehouse"),
    )
)

GOLD_ROOT = LAKEHOUSE_ROOT / "gold"
MAX_ROWS_PER_TABLE = 10_000
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_INITIAL_BACKOFF_SECONDS = 1.0
TRANSIENT_POSTGRES_ERRORS = (
    psycopg.OperationalError,
    psycopg.InterfaceError,
)


LINE_UPSERT = """
INSERT INTO {table} (
    window_start, window_end, route_id, line_name,
    event_count, delayed_trip_count,
    average_delay_minutes, max_delay_minutes
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (window_start, route_id) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    line_name = EXCLUDED.line_name,
    event_count = EXCLUDED.event_count,
    delayed_trip_count = EXCLUDED.delayed_trip_count,
    average_delay_minutes = EXCLUDED.average_delay_minutes,
    max_delay_minutes = EXCLUDED.max_delay_minutes
"""


STATION_UPSERT = """
INSERT INTO {table} (
    event_date, stop_id, stop_name, delayed_event_count,
    average_delay_minutes, max_delay_minutes, event_count
)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_date, stop_id) DO UPDATE SET
    stop_name = EXCLUDED.stop_name,
    delayed_event_count = EXCLUDED.delayed_event_count,
    average_delay_minutes = EXCLUDED.average_delay_minutes,
    max_delay_minutes = EXCLUDED.max_delay_minutes,
    event_count = EXCLUDED.event_count
"""


def collect_small_table(dataframe, table_name):
    rows = dataframe.limit(MAX_ROWS_PER_TABLE + 1).collect()
    if len(rows) > MAX_ROWS_PER_TABLE:
        raise ValueError(
            f"{table_name} dépasse {MAX_ROWS_PER_TABLE} lignes : "
            "arrêt pour éviter de tout charger sur le Mac."
        )
    return rows


def publish_gold_dataframes(
    lines: DataFrame,
    stations: DataFrame,
    lakehouse_root: Path,
    target_schema: str,
    *,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    initial_backoff_seconds: float = DEFAULT_INITIAL_BACKOFF_SECONDS,
    sleeper=time.sleep,
) -> tuple[int, int]:
    if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
        raise ValueError("max_attempts doit être un entier strictement positif.")
    if (
        isinstance(initial_backoff_seconds, bool)
        or not isinstance(initial_backoff_seconds, (int, float))
        or not math.isfinite(initial_backoff_seconds)
        or initial_backoff_seconds < 0
    ):
        raise ValueError("initial_backoff_seconds doit être un nombre fini positif ou nul.")

    validate_postgres_target(
        lakehouse_root=lakehouse_root,
        target_schema=target_schema,
        project_root=PROJECT_ROOT,
    )

    lines = lines.select(
        date_format("window_start", "yyyy-MM-dd HH:mm:ss")
        .alias("window_start_utc"),
        date_format("window_end", "yyyy-MM-dd HH:mm:ss")
        .alias("window_end_utc"),
        "route_id",
        "line_name",
        "event_count",
        "delayed_trip_count",
        "average_delay_minutes",
        "max_delay_minutes",
    )

    line_rows = [
        (
            datetime.fromisoformat(row.window_start_utc),
            datetime.fromisoformat(row.window_end_utc),
            row.route_id,
            row.line_name,
            row.event_count,
            row.delayed_trip_count,
            row.average_delay_minutes,
            row.max_delay_minutes,
        )
        for row in collect_small_table(lines, "Gold par ligne")
    ]
    station_rows = [
        (
            row.event_date,
            row.stop_id,
            row.stop_name,
            row.delayed_event_count,
            row.average_delay_minutes,
            row.max_delay_minutes,
            row.event_count,
        )
        for row in collect_small_table(
            stations, "Gold par gare"
        )
    ]

    for attempt in range(1, max_attempts + 1):
        try:
            with psycopg.connect(
                host=os.getenv("POSTGRES_HOST", "localhost"),
                port=int(os.getenv("POSTGRES_PORT", "5432")),
                dbname=os.environ["POSTGRES_DB"],
                user=os.environ["POSTGRES_USER"],
                password=os.environ["POSTGRES_PASSWORD"],
            ) as connection:
                with connection.cursor() as cursor:
                    cursor.executemany(
                        sql.SQL(LINE_UPSERT).format(
                            table=sql.Identifier(
                                target_schema,
                                "gold_delay_by_line_15min",
                            )
                        ),
                        line_rows,
                    )

                    cursor.executemany(
                        sql.SQL(STATION_UPSERT).format(
                            table=sql.Identifier(
                                target_schema,
                                "gold_station_delay_daily",
                            )
                        ),
                        station_rows,
                    )
            return len(line_rows), len(station_rows)
        except TRANSIENT_POSTGRES_ERRORS as error:
            if attempt >= max_attempts:
                raise
            delay = initial_backoff_seconds * (2 ** (attempt - 1))
            print(
                f"Publication PostgreSQL échouée (tentative {attempt}/{max_attempts}) : "
                f"{type(error).__name__}. Nouvelle tentative dans {delay:.1f}s.",
                flush=True,
            )
            sleeper(delay)

    raise RuntimeError("Publication PostgreSQL interrompue sans résultat.")


def main() -> None:
    target_schema = os.getenv("POSTGRES_TARGET_SCHEMA", "public")

    validate_postgres_target(
        lakehouse_root=LAKEHOUSE_ROOT,
        target_schema=target_schema,
        project_root=PROJECT_ROOT,
    )

    print(f"Gold source : {GOLD_ROOT}")
    print(f"Schéma PostgreSQL cible : {target_schema}")

    builder = (
        SparkSession.builder
        .appName("sncf-publish-gold-postgres")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        lines = spark.read.format("delta").load(
            str(GOLD_ROOT / "delay_by_line_15min")
        )
        stations = spark.read.format("delta").load(
            str(GOLD_ROOT / "station_delay_daily")
        )

        line_count, station_count = publish_gold_dataframes(
            lines=lines,
            stations=stations,
            lakehouse_root=LAKEHOUSE_ROOT,
            target_schema=target_schema,
        )

        print(f"Gold line rows published: {line_count}")
        print(f"Gold station rows published: {station_count}")
        print("Gold-to-PostgreSQL publication completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()