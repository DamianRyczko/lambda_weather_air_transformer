import logging

import duckdb

from lambda_weather_air_transformer.config import (
    GIOS_BRONZE,
    GIOS_BRONZE_ARCHIVE,
    GIOS_INDEX_SILVER_ALL,
    GIOS_INDEX_SILVER_LIVE,
    GIOS_INDEX_UNIT,
    GIOS_SILVER_ALL,
    GIOS_SILVER_ARCHIVE,
    GIOS_SILVER_LIVE,
    write_parquet,
)

WROCLAW_STATIONS = ("DsWrocWybCon", "DsWrocAlWisn", "DsWrocBartni")

logger = logging.getLogger(__name__)

def transform_gios_archive(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming GIOS archive")
    gios = s3_con.sql(f"""
        SELECT
            data - INTERVAL 1 HOUR AS measured_at,
            kod_stacji             AS station_code,
            wskaznik               AS parameter,
            first(wartosc)         AS value,
            units.unit
        FROM read_csv(
            '{root}/{GIOS_BRONZE_ARCHIVE}',
            hive_partitioning = true
        ) AS bronze
        JOIN units ON units.parameter = bronze.wskaznik  -- an indicator without a unit in UNITS is left out
        WHERE kod_stacji IN {WROCLAW_STATIONS}
          AND wartosc IS NOT NULL
        GROUP BY ALL
        ORDER BY measured_at
    """)
    if logger.isEnabledFor(logging.DEBUG):
        row = gios.count("*").fetchall()
        logger.debug("Fetched %s unique gios archive rows", row[0][0])
    return gios


def transform_gios_live(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming GIOS live")
    gios = s3_con.sql(f"""
        WITH archive_end AS (
            SELECT max(measured_at) AS cutoff
            FROM read_parquet('{root}/{GIOS_SILVER_ARCHIVE}')
        ),
        readings AS (
            SELECT
                h.fetched_at,
                timezone('UTC', timezone('Europe/Warsaw', r.date)) AS measured_at,
                s.station_code,
                sen.indicator_code AS parameter,
                r.value
            FROM read_json(
                '{root}/{GIOS_BRONZE}',
                hive_partitioning = true
            ) AS h,
                UNNEST(h.stations)   AS t1(s),
                UNNEST(s.sensors)    AS t2(sen),
                UNNEST(sen.readings) AS t3(r)
            WHERE r.value IS NOT NULL
        )
        SELECT measured_at, station_code, parameter, value, unit
        FROM readings
        JOIN units USING (parameter)
        WHERE measured_at > (SELECT cutoff FROM archive_end)
        QUALIFY row_number() OVER (PARTITION BY station_code, parameter, measured_at ORDER BY fetched_at DESC) = 1  -- newest snapshot wins
        ORDER BY measured_at
    """)
    if logger.isEnabledFor(logging.DEBUG):
        row = gios.count("*").fetchall()
        logger.debug("Fetched %s unique gios live rows", row[0][0])
    return gios


def transform_gios_index_live(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming GIOS air index live")
    gios_index = s3_con.sql(f"""
        WITH stations AS (
            SELECT
                h.fetched_at,
                s.station_code,
                s.air_indexes AS idx
            FROM read_json(
                '{root}/{GIOS_BRONZE}',
                hive_partitioning = true
            ) AS h,
                UNNEST(h.stations) AS t1(s)
        ),
        long AS (
            SELECT fetched_at, station_code, 'PM10'  AS parameter, idx.pm_10_index_reading AS value, idx.pm_10_index_reading_date AS source_date FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'PM2.5' AS parameter, idx.pm_25_index_reading AS value, idx.pm_25_index_reading_date AS source_date FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'NO2'   AS parameter, idx.NO2_index_reading   AS value, idx.NO2_index_reading_date   AS source_date FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'O3'    AS parameter, idx.O3_index_reading    AS value, idx.O3_index_reading_date    AS source_date FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'SO2'   AS parameter, idx.SO2_index_reading   AS value, idx.SO2_index_reading_date   AS source_date FROM stations
        )
        SELECT
            timezone('UTC', timezone('Europe/Warsaw', source_date::TIMESTAMP)) AS measured_at,
            station_code,
            parameter,
            value,
            '{GIOS_INDEX_UNIT}' AS unit
        FROM long
        WHERE source_date IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY station_code, parameter, source_date ORDER BY fetched_at DESC) = 1
        ORDER BY measured_at
    """)
    if logger.isEnabledFor(logging.DEBUG):
        row = gios_index.count("*").fetchall()
        logger.debug("Fetched %s unique gios index rows", row[0][0])
    return gios_index


def save_gios_archive_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    gios = transform_gios_archive(s3_con=s3_con, root=root)
    write_parquet(gios, f"{root}/{GIOS_SILVER_ARCHIVE}")
    logger.info("Saved GIOS archive partition to %s/%s", root, GIOS_SILVER_ARCHIVE)


def save_gios_live_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    gios = transform_gios_live(s3_con=s3_con, root=root)
    write_parquet(gios, f"{root}/{GIOS_SILVER_LIVE}")
    logger.info("Saved GIOS live partition to %s/%s", root, GIOS_SILVER_LIVE)


def save_gios_index_live_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    gios_index = transform_gios_index_live(s3_con=s3_con, root=root)
    write_parquet(gios_index, f"{root}/{GIOS_INDEX_SILVER_LIVE}")
    logger.info("Saved GIOS air index live partition to %s/%s", root, GIOS_INDEX_SILVER_LIVE)


def read_gios_silver(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    return s3_con.sql(f"""
        SELECT *
        FROM read_parquet(
            '{root}/{GIOS_SILVER_ALL}',
            hive_partitioning = true,
            union_by_name     = true
        )
    """)


def read_gios_index_silver(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    return s3_con.sql(f"""
        SELECT *
        FROM read_parquet(
            '{root}/{GIOS_INDEX_SILVER_ALL}',
            hive_partitioning = true,
            union_by_name     = true
        )
    """)


def read_gios_recent(s3_con: duckdb.DuckDBPyConnection, root: str, hours: int = 48) -> duckdb.DuckDBPyRelation:
    return s3_con.sql(f"""
        SELECT *
        FROM read_parquet(
            '{root}/{GIOS_SILVER_ALL}',
            hive_partitioning = true,
            union_by_name     = true
        )
        WHERE source = 'live'
          AND measured_at >= timezone('UTC', now()) - to_hours($hours)
    """, params={"hours": hours})
