import shutil
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import duckdb
from bronze import write_silver

from lambda_weather_air_transformer.config import (
    GIOS_INDEX_SILVER_LIVE,
    GIOS_SILVER_LIVE,
    GOLD,
    GOLD_APP,
    GOLD_UNITS,
    IMGW_METEO_SILVER_LIVE,
    OPENMETEO_AIR_SILVER_LIVE,
    OPENMETEO_CURRENT_SILVER_LIVE,
    connect,
)
from lambda_weather_air_transformer.gold import transform_app_data
from lambda_weather_air_transformer.main import main

POLLUTANTS = ["NO2", "O3", "PM10", "PM2.5", "SO2"]
TRAIN_COLUMNS = ["measured_at", *POLLUTANTS, "temperature", "relative_humidity", "atmospheric_pressure", "precipitation",
                 "wind_speed", "wind_direction", "wind_gusts", "soil_temperature", "cloud_cover", "boundary_layer_height",
                 "boundary_layer_height_source"]
APP_COLUMNS = [
    "measured_at",
    "imgw_ground_temperature", "imgw_air_temperature", "imgw_relative_humidity", "imgw_precipitation_10min",
    "imgw_wind_direction", "imgw_wind_speed", "imgw_wind_max_speed", "imgw_wind_max_speed_10min",
    "openmeteo_air_temperature", "openmeteo_relative_humidity", "openmeteo_atmospheric_pressure", "openmeteo_precipitation",
    "openmeteo_wind_speed", "openmeteo_wind_direction", "openmeteo_wind_gusts", "openmeteo_cloud_cover",
    "openmeteo_boundary_layer_height",
    "cams_PM10", "cams_PM2.5", "cams_NO2", "cams_O3", "cams_SO2",
    *[f"gios_index_WybCon_{pollutant}" for pollutant in POLLUTANTS],
    *[f"gios_WybCon_{pollutant}" for pollutant in POLLUTANTS],
]


def run_pipeline(root: Path) -> None:
    with patch.object(sys, "argv", ["lambda-weather-air-transformer", "--local-dir", str(root)]):
        main()


def read_outputs(root: Path) -> dict[str, tuple[list[str], list[tuple]]]:
    """Every silver and gold file under root -> (columns, rows sorted), so only the content is compared."""
    outputs = {}
    for path in sorted([*root.glob("silver/**/*.parquet"), *root.glob("gold/*.parquet")]):
        columns = duckdb.read_parquet(str(path)).columns
        rows = duckdb.execute(f"SELECT * FROM '{path}' ORDER BY ALL").fetchall()
        outputs[str(path.relative_to(root))] = (columns, rows)
    return outputs


def empty_columns(path: Path) -> list[str]:
    gold = duckdb.read_parquet(str(path))
    counts = duckdb.execute(f"SELECT count(COLUMNS(*)) FROM '{path}'").fetchall()[0]
    return [column for column, count in zip(gold.columns, counts) if count == 0]


def test_app_data_puts_imgw_reading_into_the_hour_it_ends(tmp_path: Path):
    hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0, tzinfo=None) - timedelta(hours=3)
    write_silver(tmp_path / IMGW_METEO_SILVER_LIVE, [
        (hour, "351160425", "air_temperature", 1.0),
        (hour + timedelta(minutes=10), "351160425", "air_temperature", 2.0),
    ])
    for table, parameter in [(GIOS_SILVER_LIVE, "PM10"), (GIOS_INDEX_SILVER_LIVE, "PM10"),
                             (OPENMETEO_AIR_SILVER_LIVE, "PM10"), (OPENMETEO_CURRENT_SILVER_LIVE, "air_temperature")]:
        write_silver(tmp_path / table, [(hour, "DsWrocWybCon", parameter, 0.0)])  

    app_data = transform_app_data(connect(str(tmp_path)), str(tmp_path))
    imgw = dict(app_data.select("measured_at, imgw_air_temperature").fetchall())

    assert imgw[hour] == 1.0
    assert imgw[hour + timedelta(hours=1)] == 2.0


def test_train_dataset_has_every_model_column_filled(pipeline_root: Path):
    columns = duckdb.read_parquet(str(pipeline_root / GOLD)).columns

    assert columns == TRAIN_COLUMNS
    assert empty_columns(pipeline_root / GOLD) == []

def test_app_data_has_every_app_column_filled(pipeline_root: Path):
    columns = duckdb.read_parquet(str(pipeline_root / GOLD_APP)).columns

    assert sorted(columns) == sorted(APP_COLUMNS)
    assert empty_columns(pipeline_root / GOLD_APP) == []


def test_every_gold_column_has_a_unit(pipeline_root: Path):
    rows = duckdb.execute(f"SELECT column_name FROM '{pipeline_root / GOLD_UNITS}'").fetchall()
    columns = set(TRAIN_COLUMNS + APP_COLUMNS) - {"measured_at", "boundary_layer_height_source"}

    assert columns - {column for (column,) in rows} == set()


def test_second_run_over_the_same_bronze_gives_the_same_silver_and_gold(pipeline_root: Path, tmp_path: Path):
    second_root = tmp_path / "data"
    shutil.copytree(pipeline_root, second_root)

    run_pipeline(second_root)

    first = read_outputs(pipeline_root)
    assert len(first) > 0
    assert read_outputs(second_root) == first
