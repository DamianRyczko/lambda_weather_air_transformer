import logging

import duckdb

from lambda_weather_air_transformer.config import (
    GOLD,
    GOLD_APP,
    GOLD_PREDICTION,
    GOLD_UNITS,
    PREDICTION_DAYS,
    write_parquet,
)
from lambda_weather_air_transformer.gios import (
    read_gios_index_silver,
    read_gios_silver,
)
from lambda_weather_air_transformer.imgw import read_imgw_meteo_silver
from lambda_weather_air_transformer.openmeteo import (
    read_openmeteo_air_silver,
    read_openmeteo_current_silver,
    read_openmeteo_weather_silver,
)

logger = logging.getLogger(__name__)

SELECTED_STATION = "DsWrocWybCon"

def transform_silver(s3_con: duckdb.DuckDBPyConnection, root: str, hours_ahead: int = 0) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming Silver data")
    read_gios_silver(s3_con=s3_con, root=root).filter(f"station_code = '{SELECTED_STATION}'").create_view("gios")
    read_openmeteo_weather_silver(s3_con=s3_con, root=root).create_view("openmeteo")
    train_data = s3_con.sql("""
                    WITH spine AS (
                        SELECT unnest(generate_series(
                            min(measured_at),
                            date_trunc('hour', timezone('UTC', now())) + to_hours($hours_ahead),
                            INTERVAL 1 HOUR
                        )) AS measured_at
                        FROM gios
                    ),
                    gios_hourly AS (
                        PIVOT gios
                        ON parameter IN ('NO2', 'O3', 'PM10', 'PM2.5', 'SO2')
                        USING first(value)
                        GROUP BY measured_at
                    ),
                    openmeteo_hourly AS (
                        PIVOT openmeteo
                        ON parameter IN ('air_temperature', 'relative_humidity', 'atmospheric_pressure', 'precipitation', 'wind_speed',
                                         'wind_direction', 'wind_gusts', 'soil_temperature', 'cloud_cover', 'boundary_layer_height')
                        USING first(value)
                        GROUP BY measured_at
                    ),
                    blh_source AS (
                        SELECT measured_at, boundary_layer_height_source
                        FROM openmeteo
                        WHERE parameter = 'boundary_layer_height'
                    )
                    SELECT
                    spine.measured_at,
                    gios_hourly.NO2,
                    gios_hourly.O3,
                    gios_hourly.PM10,
                    gios_hourly."PM2.5",
                    gios_hourly.SO2,
                    openmeteo_hourly.air_temperature AS temperature,  -- the trained models expect the old feature name
                    openmeteo_hourly.relative_humidity,
                    openmeteo_hourly.atmospheric_pressure,
                    openmeteo_hourly.precipitation,
                    openmeteo_hourly.wind_speed,
                    openmeteo_hourly.wind_direction,
                    openmeteo_hourly.wind_gusts,
                    openmeteo_hourly.soil_temperature,
                    openmeteo_hourly.cloud_cover,
                    openmeteo_hourly.boundary_layer_height,
                    blh_source.boundary_layer_height_source
                    FROM spine
                    LEFT JOIN gios_hourly USING (measured_at)
                    LEFT JOIN openmeteo_hourly USING (measured_at)
                    LEFT JOIN blh_source USING (measured_at)
                    ORDER BY measured_at
                    """, params={"hours_ahead": hours_ahead})

    if logger.isEnabledFor(logging.DEBUG):
        row = train_data.count("*").fetchall()
        logger.debug("Fetched %s unique train data rows", row[0][0])
    return train_data

def save_train_data_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    train_data = transform_silver(s3_con=s3_con, root=root)
    write_parquet(train_data, f"{root}/{GOLD}")
    logger.info("Saved train dataset to %s/%s", root, GOLD)


def transform_prediction_data(s3_con: duckdb.DuckDBPyConnection, root: str, days: int = PREDICTION_DAYS, hours_ahead: int = 24) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming prediction data")
    transform_silver(s3_con=s3_con, root=root, hours_ahead=hours_ahead).create_view("train_data")
    prediction_data = s3_con.sql("""
        SELECT *
        FROM train_data
        WHERE measured_at >= timezone('UTC', now()) - to_days($days)
        ORDER BY measured_at
    """, params={"days": days})
    if logger.isEnabledFor(logging.DEBUG):
        row = prediction_data.count("*").fetchall()
        logger.debug("Fetched %s unique prediction data rows", row[0][0])
    return prediction_data


def save_prediction_data_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str, days: int = PREDICTION_DAYS, hours_ahead: int = 24) -> None:
    prediction_data = transform_prediction_data(s3_con=s3_con, root=root, days=days, hours_ahead=hours_ahead)
    write_parquet(prediction_data, f"{root}/{GOLD_PREDICTION}")
    logger.info("Saved prediction dataset to %s/%s", root, GOLD_PREDICTION)


def transform_app_data(s3_con: duckdb.DuckDBPyConnection, root: str, days: int = 8, hours_ahead: int = 24) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming app data")
    read_imgw_meteo_silver(s3_con=s3_con, root=root).create_view("imgwmeteo")
    read_openmeteo_current_silver(s3_con=s3_con, root=root).create_view("openmeteo_current")
    read_openmeteo_air_silver(s3_con=s3_con, root=root).create_view("cams")
    read_gios_index_silver(s3_con=s3_con, root=root).create_view("gios_index")
    read_gios_silver(s3_con=s3_con, root=root).create_view("gios")
    gios_stations = s3_con.sql("""
        PIVOT (
            SELECT
                measured_at,
                concat('gios_', replace(station_code, 'DsWroc', ''), '_', parameter) AS column_name,
                value
            FROM gios
        )
        ON column_name
        USING first(value)
        GROUP BY measured_at
    """)
    s3_con.register("gios_stations", gios_stations)  # a PIVOT can't be a view
    gios_index_stations = s3_con.sql("""
        PIVOT (
            SELECT
                measured_at,
                concat('gios_index_', replace(station_code, 'DsWroc', ''), '_', parameter) AS column_name,
                value
            FROM gios_index
        )
        ON column_name
        USING first(value)
        GROUP BY measured_at
    """)
    s3_con.register("gios_index_stations", gios_index_stations)
    app_data = s3_con.sql("""
        WITH spine AS (
            SELECT unnest(generate_series(
                date_trunc('hour', timezone('UTC', now()) - to_days($days)),
                date_trunc('hour', timezone('UTC', now())) + to_hours($hours_ahead),
                INTERVAL 1 HOUR
            )) AS measured_at
        ),
        imgw_bucketed AS (
            SELECT
                date_trunc('hour', measured_at - INTERVAL 1 MICROSECOND) + INTERVAL 1 HOUR AS hour,  -- reading in (t-1h, t] belongs to hour t
                *
            FROM imgwmeteo
            WHERE measured_at > timezone('UTC', now()) - to_days($days + 1)
        ),
        imgw_newest AS (
            SELECT hour, parameter, value
            FROM imgw_bucketed
            QUALIFY row_number() OVER (PARTITION BY hour, parameter ORDER BY measured_at DESC) = 1  -- per hour the newest reading of each parameter
        ),
        imgw_hourly AS (
            PIVOT imgw_newest
            ON parameter IN ('ground_temperature', 'air_temperature', 'relative_humidity', 'precipitation_10min',
                             'wind_direction', 'wind_speed', 'wind_max_speed', 'wind_max_speed_10min')
            USING first(value)
            GROUP BY hour
        ),
        openmeteo_hourly AS (
            PIVOT openmeteo_current
            ON parameter IN ('air_temperature', 'relative_humidity', 'atmospheric_pressure', 'precipitation', 'wind_speed',
                             'wind_direction', 'wind_gusts', 'cloud_cover', 'boundary_layer_height')
            USING first(value)
            GROUP BY measured_at
        ),
        cams_hourly AS (
            PIVOT cams
            ON parameter IN ('PM10', 'PM2.5', 'NO2', 'O3', 'SO2')
            USING first(value)
            GROUP BY measured_at
        )
        SELECT
            spine.measured_at,
            imgw_hourly.ground_temperature   AS imgw_ground_temperature,
            imgw_hourly.air_temperature      AS imgw_air_temperature,
            imgw_hourly.relative_humidity    AS imgw_relative_humidity,
            imgw_hourly.precipitation_10min  AS imgw_precipitation_10min,
            imgw_hourly.wind_direction       AS imgw_wind_direction,
            imgw_hourly.wind_speed           AS imgw_wind_speed,
            imgw_hourly.wind_max_speed       AS imgw_wind_max_speed,
            imgw_hourly.wind_max_speed_10min AS imgw_wind_max_speed_10min,
            openmeteo_hourly.air_temperature       AS openmeteo_air_temperature,
            openmeteo_hourly.relative_humidity     AS openmeteo_relative_humidity,
            openmeteo_hourly.atmospheric_pressure  AS openmeteo_atmospheric_pressure,
            openmeteo_hourly.precipitation         AS openmeteo_precipitation,
            openmeteo_hourly.wind_speed            AS openmeteo_wind_speed,
            openmeteo_hourly.wind_direction        AS openmeteo_wind_direction,
            openmeteo_hourly.wind_gusts            AS openmeteo_wind_gusts,
            openmeteo_hourly.cloud_cover           AS openmeteo_cloud_cover,
            openmeteo_hourly.boundary_layer_height AS openmeteo_boundary_layer_height,
            cams_hourly.PM10    AS cams_PM10,
            cams_hourly."PM2.5" AS "cams_PM2.5",
            cams_hourly.NO2     AS cams_NO2,
            cams_hourly.O3      AS cams_O3,
            cams_hourly.SO2     AS cams_SO2,
            gios_index_stations.* EXCLUDE (measured_at),
            gios_stations.* EXCLUDE (measured_at)
        FROM spine
        LEFT JOIN imgw_hourly ON imgw_hourly.hour = spine.measured_at
        LEFT JOIN openmeteo_hourly ON openmeteo_hourly.measured_at = spine.measured_at
        LEFT JOIN cams_hourly ON cams_hourly.measured_at = spine.measured_at
        LEFT JOIN gios_index_stations ON gios_index_stations.measured_at = spine.measured_at
        LEFT JOIN gios_stations ON gios_stations.measured_at = spine.measured_at
        WHERE spine.measured_at >= timezone('UTC', now()) - to_days($days)
        ORDER BY spine.measured_at
    """, params={"days": days, "hours_ahead": hours_ahead})
    if logger.isEnabledFor(logging.DEBUG):
        row = app_data.count("*").fetchall()
        logger.debug("Fetched %s unique app data rows", row[0][0])
    return app_data


def save_app_data_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str, days: int = 8, hours_ahead: int = 24) -> None:
    app_data = transform_app_data(s3_con=s3_con, root=root, days=days, hours_ahead=hours_ahead)
    write_parquet(app_data, f"{root}/{GOLD_APP}")
    logger.info("Saved app dataset to %s/%s", root, GOLD_APP)


def transform_units(s3_con: duckdb.DuckDBPyConnection, root: str) -> duckdb.DuckDBPyRelation:
    logger.info("Transforming gold units")
    read_gios_silver(s3_con=s3_con, root=root).create_view("gios")
    read_gios_index_silver(s3_con=s3_con, root=root).create_view("gios_index")
    read_imgw_meteo_silver(s3_con=s3_con, root=root).create_view("imgwmeteo")
    read_openmeteo_weather_silver(s3_con=s3_con, root=root).create_view("openmeteo")
    read_openmeteo_current_silver(s3_con=s3_con, root=root).create_view("openmeteo_current")
    read_openmeteo_air_silver(s3_con=s3_con, root=root).create_view("cams")
    # one row per gold column, named the way transform_silver and transform_app_data name them
    units = s3_con.sql("""
        SELECT parameter AS column_name, unit FROM gios
        UNION
        SELECT if(parameter = 'air_temperature', 'temperature', parameter), unit FROM openmeteo
        UNION
        SELECT 'imgw_' || parameter, unit FROM imgwmeteo
        UNION
        SELECT 'openmeteo_' || parameter, unit FROM openmeteo_current
        UNION
        SELECT 'cams_' || parameter, unit FROM cams
        UNION
        SELECT concat('gios_index_', replace(station_code, 'DsWroc', ''), '_', parameter), unit FROM gios_index
        UNION
        SELECT concat('gios_', replace(station_code, 'DsWroc', ''), '_', parameter), unit FROM gios
        ORDER BY column_name
    """)
    if logger.isEnabledFor(logging.DEBUG):
        row = units.count("*").fetchall()
        logger.debug("Fetched %s gold units", row[0][0])
    return units


def save_units_to_parquet(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    units = transform_units(s3_con=s3_con, root=root)
    write_parquet(units, f"{root}/{GOLD_UNITS}")
    logger.info("Saved gold units to %s/%s", root, GOLD_UNITS)
