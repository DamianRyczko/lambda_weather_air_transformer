import logging

import duckdb

from lambda_weather_air_transformer.config import (
    IMGW_BRONZE,
    IMGW_BRONZE_METEO_ARCHIVE,
    IMGW_BRONZE_SYNOP_ARCHIVE,
    IMGW_METEO_SILVER_ALL,
    IMGW_METEO_SILVER_ARCHIVE,
    IMGW_METEO_SILVER_LIVE,
    IMGW_SYNOP_SILVER_ALL,
    IMGW_SYNOP_SILVER_ARCHIVE,
    IMGW_SYNOP_SILVER_LIVE,
    write_parquet,
)

SELECTED_METEO_STATION = "351160425"

logger = logging.getLogger(__name__)


def transform_imgw_meteo_archive(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming IMGW meteo archive")
    imgw_meteo = s3_con.sql(f"""
        WITH names (parametr, parameter) AS (
            VALUES
                ('temperatura_gruntu',        'ground_temperature'),
                ('temperatura_powietrza',     'air_temperature'),
                ('wiatr_kierunek',            'wind_direction'),
                ('wiatr_srednia_predkosc',    'wind_speed'),
                ('wiatr_predkosc_maksymalna', 'wind_max_speed'),
                ('wiatr_poryw_10min',         'wind_max_speed_10min'),
                ('wilgotnosc_wzgledna',       'relative_humidity'),
                ('opad_10min',                'precipitation_10min')
        )
        SELECT
            data                AS measured_at,
            kod_stacji::VARCHAR AS station_code,
            parameter,
            first(wartosc)      AS value,
            unit
        FROM read_csv(
            '{root}/{IMGW_BRONZE_METEO_ARCHIVE}',
            delim = ';',
            header = true,
            hive_partitioning = true
        )
        JOIN names USING (parametr)
        JOIN units USING (parameter)
        WHERE kod_stacji::VARCHAR = '{SELECTED_METEO_STATION}'
          AND wartosc IS NOT NULL
        GROUP BY ALL
        ORDER BY measured_at
    """)
    if logger.isEnabledFor(logging.DEBUG):
        row = imgw_meteo.count("*").fetchall()
        logger.debug("Fetched %s unique imgw meteo archive rows", row[0][0])
    return imgw_meteo


def transform_imgw_meteo_live(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming IMGW meteo live")
    imgw_meteo = s3_con.sql(f"""
        WITH archive_end AS (
            SELECT max(measured_at) AS cutoff
            FROM read_parquet('{root}/{IMGW_METEO_SILVER_ARCHIVE}')
        ),
        stations AS (
            SELECT
                h.fetched_at,
                s.id::VARCHAR AS station_code,
                s.reading     AS r
            FROM read_json(
                '{root}/{IMGW_BRONZE}',
                hive_partitioning = true
            ) AS h,
                UNNEST(h.meteo_stations) AS t1(s)
        ),
        long AS (  -- every value keeps its own *_date as measured_at
            SELECT fetched_at, station_code, 'ground_temperature'   AS parameter, r.ground_temperature   AS value, r.ground_temperature_date   AS measured_at FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'air_temperature'      AS parameter, r.air_temperature      AS value, r.air_temperature_date      AS measured_at FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'wind_direction'       AS parameter, r.wind_direction       AS value, r.wind_direction_date       AS measured_at FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'wind_speed'           AS parameter, r.wind_avg_speed       AS value, r.wind_avg_speed_date       AS measured_at FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'wind_max_speed'       AS parameter, r.wind_max_speed       AS value, r.wind_max_speed_date       AS measured_at FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'wind_max_speed_10min' AS parameter, r.wind_max_speed_10min AS value, r.wind_max_speed_10min_date AS measured_at FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'relative_humidity'    AS parameter, r.relative_humidity    AS value, r.relative_humidity_date    AS measured_at FROM stations
            UNION ALL
            SELECT fetched_at, station_code, 'precipitation_10min'  AS parameter, r.precipitation_10min  AS value, r.precipitation_10min_date  AS measured_at FROM stations
        )
        SELECT measured_at, station_code, parameter, value, unit
        FROM long
        JOIN units USING (parameter)
        WHERE value IS NOT NULL
          AND measured_at > (SELECT cutoff FROM archive_end)
        QUALIFY row_number() OVER (PARTITION BY station_code, parameter, measured_at ORDER BY fetched_at DESC) = 1
        ORDER BY measured_at
    """)
    if logger.isEnabledFor(logging.DEBUG):
        row = imgw_meteo.count("*").fetchall()
        logger.debug("Fetched %s unique imgw meteo live rows", row[0][0])
    return imgw_meteo


def transform_imgw_synop_archive(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming IMGW synop archive")
    imgw_synop = s3_con.sql(f"""
        WITH readings AS (
            SELECT DISTINCT
                data_pomiaru + to_hours(godzina_pomiaru::INT) AS measured_at,
                temperatura         AS air_temperature,
                predkosc_wiatru     AS wind_speed,
                kierunek_wiatru     AS wind_direction,
                wilgotnosc_wzgledna AS relative_humidity,
                suma_opadu          AS total_precipitation,
                cisnienie           AS atmospheric_pressure
            FROM read_csv(
                '{root}/{IMGW_BRONZE_SYNOP_ARCHIVE}',
                delim = ',',
                header = true,
                hive_partitioning = true
            )
        ),
        long AS (
            UNPIVOT readings
            ON COLUMNS(* EXCLUDE (measured_at))
            INTO NAME parameter VALUE value
        )
        SELECT measured_at, parameter, value, unit
        FROM long
        JOIN units USING (parameter)
        ORDER BY measured_at
    """)
    if logger.isEnabledFor(logging.DEBUG):
        row = imgw_synop.count("*").fetchall()
        logger.debug("Fetched %s unique imgw synop archive rows", row[0][0])
    return imgw_synop


def transform_imgw_synop_live(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming IMGW synop live")
    imgw_synop = s3_con.sql(f"""
        WITH archive_end AS (
            SELECT max(measured_at) AS cutoff
            FROM read_parquet('{root}/{IMGW_SYNOP_SILVER_ARCHIVE}')
        ),
        readings AS (
            SELECT DISTINCT
                s.reading.date + to_hours(s.reading.hour::INT) AS measured_at,
                s.reading.temperature          AS air_temperature,
                s.reading.wind_speed           AS wind_speed,
                s.reading.wind_direction       AS wind_direction,
                s.reading.relative_humidity    AS relative_humidity,
                s.reading.total_precipitation  AS total_precipitation,
                s.reading.atmospheric_pressure AS atmospheric_pressure
            FROM read_json(
                '{root}/{IMGW_BRONZE}',
                hive_partitioning = true
            ) AS h,
                UNNEST(h.synop_stations) AS t1(s)
            WHERE measured_at > (SELECT cutoff FROM archive_end)
        ),
        long AS (
            UNPIVOT readings
            ON COLUMNS(* EXCLUDE (measured_at))
            INTO NAME parameter VALUE value
        )
        SELECT measured_at, parameter, value, unit
        FROM long
        JOIN units USING (parameter)
        ORDER BY measured_at
    """)
    if logger.isEnabledFor(logging.DEBUG):
        row = imgw_synop.count("*").fetchall()
        logger.debug("Fetched %s unique imgw synop live rows", row[0][0])
    return imgw_synop


def save_imgw_meteo_archive_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    imgw_meteo = transform_imgw_meteo_archive(s3_con=s3_con, root=root)
    write_parquet(imgw_meteo, f"{root}/{IMGW_METEO_SILVER_ARCHIVE}")
    logger.info("Saved IMGW meteo archive partition to %s/%s", root, IMGW_METEO_SILVER_ARCHIVE)


def save_imgw_meteo_live_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    imgw_meteo = transform_imgw_meteo_live(s3_con=s3_con, root=root)
    write_parquet(imgw_meteo, f"{root}/{IMGW_METEO_SILVER_LIVE}")
    logger.info("Saved IMGW meteo live partition to %s/%s", root, IMGW_METEO_SILVER_LIVE)


def save_imgw_synop_archive_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    imgw_synop = transform_imgw_synop_archive(s3_con=s3_con, root=root)
    write_parquet(imgw_synop, f"{root}/{IMGW_SYNOP_SILVER_ARCHIVE}")
    logger.info("Saved IMGW synop archive partition to %s/%s", root, IMGW_SYNOP_SILVER_ARCHIVE)


def save_imgw_synop_live_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    imgw_synop = transform_imgw_synop_live(s3_con=s3_con, root=root)
    write_parquet(imgw_synop, f"{root}/{IMGW_SYNOP_SILVER_LIVE}")
    logger.info("Saved IMGW synop live partition to %s/%s", root, IMGW_SYNOP_SILVER_LIVE)


def read_imgw_meteo_silver(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    return s3_con.sql(f"""
        SELECT *
        FROM read_parquet(
            '{root}/{IMGW_METEO_SILVER_ALL}',
            hive_partitioning = true,
            union_by_name     = true
        )
    """)


def read_imgw_synop_silver(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    return s3_con.sql(f"""
        SELECT *
        FROM read_parquet(
            '{root}/{IMGW_SYNOP_SILVER_ALL}',
            hive_partitioning = true,
            union_by_name     = true
        )
    """)
