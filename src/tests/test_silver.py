from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
from bronze import (
    gios_station,
    imgw_meteo_reading,
    openmeteo_hourly,
    write_silver,
    write_snapshot,
)

from lambda_weather_air_transformer.config import (
    GIOS_INDEX_SILVER_LIVE,
    GIOS_SILVER_ARCHIVE,
    GIOS_SILVER_LIVE,
    IMGW_METEO_SILVER_ARCHIVE,
    IMGW_METEO_SILVER_LIVE,
    IMGW_SYNOP_SILVER_ARCHIVE,
    IMGW_SYNOP_SILVER_LIVE,
    OPENMETEO_AIR_SILVER_ARCHIVE,
    OPENMETEO_AIR_SILVER_LIVE,
    OPENMETEO_CURRENT_SILVER_LIVE,
    OPENMETEO_WEATHER_SILVER_ARCHIVE,
    OPENMETEO_WEATHER_SILVER_LIVE,
    connect,
)
from lambda_weather_air_transformer.gios import transform_gios_live
from lambda_weather_air_transformer.imgw import transform_imgw_meteo_live
from lambda_weather_air_transformer.openmeteo import transform_openmeteo_weather_live

LONG_AGO = datetime(2020, 1, 1)
POLLUTANTS = {"PM10", "PM2.5", "NO2", "O3", "SO2"}
IMGW_METEO = {"ground_temperature", "air_temperature", "wind_direction", "wind_speed",
              "wind_max_speed", "wind_max_speed_10min", "relative_humidity", "precipitation_10min"}
IMGW_SYNOP = {"air_temperature", "wind_speed", "wind_direction", "relative_humidity", "total_precipitation", "atmospheric_pressure"}
OPENMETEO_WEATHER = {"air_temperature", "relative_humidity", "atmospheric_pressure", "precipitation", "wind_speed",
                     "wind_direction", "wind_gusts", "soil_temperature", "cloud_cover", "boundary_layer_height"}


def archive_ends_at(root: Path, path: str, measured_at: datetime) -> None:
    write_silver(root / path, [(measured_at, "", "PM10", 0.0)])


def test_gios_live_local_time_becomes_utc_in_winter_and_summer(tmp_path: Path):
    archive_ends_at(tmp_path, GIOS_SILVER_ARCHIVE, LONG_AGO)
    write_snapshot(tmp_path, "gios", datetime(2026, 1, 15, 12, 5, tzinfo=UTC),
                   {"stations": [gios_station("DsWrocWybCon", {"PM10": [("2026-01-15T12:00:00", 10.0)]})]})
    write_snapshot(tmp_path, "gios", datetime(2026, 7, 1, 12, 5, tzinfo=UTC),
                   {"stations": [gios_station("DsWrocWybCon", {"PM10": [("2026-07-01T12:00:00", 20.0)]})]})

    rows = transform_gios_live(connect(str(tmp_path)), str(tmp_path)).select("measured_at, value").fetchall()

    assert rows == [(datetime(2026, 1, 15, 11), 10.0), (datetime(2026, 7, 1, 10), 20.0)]


def test_gios_live_keeps_value_filled_in_later_snapshot(tmp_path: Path):
    archive_ends_at(tmp_path, GIOS_SILVER_ARCHIVE, LONG_AGO)
    hour = "2026-11-30T11:00:00"
    write_snapshot(tmp_path, "gios", datetime(2026, 11, 30, 10, 5, tzinfo=UTC),
                   {"stations": [gios_station("DsWrocWybCon", {"PM10": [(hour, None)]})]})
    write_snapshot(tmp_path, "gios", datetime(2026, 11, 30, 11, 5, tzinfo=UTC),
                   {"stations": [gios_station("DsWrocWybCon", {"PM10": [(hour, 25.0)]})]})

    rows = transform_gios_live(connect(str(tmp_path)), str(tmp_path)).select("value").fetchall()

    assert rows == [(25.0,)]



def test_gios_live_starts_after_archive(tmp_path: Path):
    archive_ends_at(tmp_path, GIOS_SILVER_ARCHIVE, datetime(2026, 11, 30, 10))
    readings = [("2026-11-30T11:00:00", 1.0), ("2026-11-30T12:00:00", 2.0)]
    write_snapshot(tmp_path, "gios", datetime(2026, 11, 30, 11, 5, tzinfo=UTC),
                   {"stations": [gios_station("DsWrocWybCon", {"PM10": readings})]})

    rows = transform_gios_live(connect(str(tmp_path)), str(tmp_path)).select("measured_at, value").fetchall()

    assert rows == [(datetime(2026, 11, 30, 11), 2.0)]


def test_imgw_meteo_live_keeps_each_value_at_its_own_time(tmp_path: Path):
    archive_ends_at(tmp_path, IMGW_METEO_SILVER_ARCHIVE, LONG_AGO)
    reading = imgw_meteo_reading({
        "air_temperature": (-4.8, datetime(2026, 11, 30, 4, 10)),
        "wind_avg_speed": (2.8, datetime(2026, 11, 30, 4, 40)),
    })
    write_snapshot(tmp_path, "imgw", datetime(2026, 11, 30, 4, 45, tzinfo=UTC),
                   {"meteo_stations": [{"id": 351160425, "reading": reading}], "synop_stations": []})

    rows = transform_imgw_meteo_live(connect(str(tmp_path)), str(tmp_path)).select("measured_at, parameter, value").fetchall()

    assert rows == [
        (datetime(2026, 11, 30, 4, 10), "air_temperature", -4.8),
        (datetime(2026, 11, 30, 4, 40), "wind_speed", 2.8),
    ]


def test_openmeteo_weather_live_keeps_newest_forecast(tmp_path: Path):
    archive_ends_at(tmp_path, OPENMETEO_WEATHER_SILVER_ARCHIVE, LONG_AGO)
    hour = datetime(2026, 11, 30, 15, tzinfo=UTC)
    for fetched_at, temperature in [(datetime(2026, 11, 30, 10, tzinfo=UTC), 1.0), (datetime(2026, 11, 30, 11, tzinfo=UTC), 2.0)]:
        write_snapshot(tmp_path, "openmeteo", fetched_at,
                       {"weather": {"hourly_forecast": openmeteo_hourly([hour], ["temperature"], temperature)}})

    rows = transform_openmeteo_weather_live(connect(str(tmp_path)), str(tmp_path)).select("parameter, value").fetchall()

    assert rows == [("air_temperature", 2.0)]


@pytest.mark.parametrize(("table", "parameters"), [
    (GIOS_SILVER_ARCHIVE, POLLUTANTS),
    (GIOS_SILVER_LIVE, POLLUTANTS),
    (GIOS_INDEX_SILVER_LIVE, POLLUTANTS),
    (IMGW_METEO_SILVER_ARCHIVE, IMGW_METEO),
    (IMGW_METEO_SILVER_LIVE, IMGW_METEO),
    (IMGW_SYNOP_SILVER_ARCHIVE, IMGW_SYNOP),
    (IMGW_SYNOP_SILVER_LIVE, IMGW_SYNOP),
    (OPENMETEO_WEATHER_SILVER_ARCHIVE, OPENMETEO_WEATHER),
    (OPENMETEO_WEATHER_SILVER_LIVE, OPENMETEO_WEATHER),
    (OPENMETEO_CURRENT_SILVER_LIVE, OPENMETEO_WEATHER - {"soil_temperature"}),
    (OPENMETEO_AIR_SILVER_ARCHIVE, POLLUTANTS),
    (OPENMETEO_AIR_SILVER_LIVE, POLLUTANTS),
])
def test_every_saved_field_reaches_silver(pipeline_root: Path, table: str, parameters: set[str]):
    rows = duckdb.execute(f"SELECT DISTINCT parameter FROM '{pipeline_root}/{table}'").fetchall()

    assert {parameter for (parameter,) in rows} == parameters
