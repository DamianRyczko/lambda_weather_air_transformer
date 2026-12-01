import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest
from bronze import (
    IMGW_METEO_FIELDS,
    OPENMETEO_AIR_FIELDS,
    OPENMETEO_WEATHER_FIELDS,
    gios_station,
    imgw_meteo_reading,
    openmeteo_hourly,
    write_csv,
    write_snapshot,
)

from lambda_weather_air_transformer.main import main

NOW = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
ARCHIVE_HOURS = [NOW - timedelta(days=10, hours=h) for h in range(3)]
LIVE_HOURS = [NOW - timedelta(hours=h) for h in range(1, 4)]
POLLUTANTS = ["PM10", "PM2.5", "NO2", "O3", "SO2"]
IMGW_METEO_NAMES = ["temperatura_gruntu", "temperatura_powietrza", "wiatr_kierunek", "wiatr_srednia_predkosc",
                    "wiatr_predkosc_maksymalna", "wiatr_poryw_10min", "wilgotnosc_wzgledna", "opad_10min"]


def local_time(t: datetime) -> datetime:
    return t.astimezone(ZoneInfo("Europe/Warsaw")).replace(tzinfo=None)


def write_gios(root: Path) -> None:
    rows = []
    for t in ARCHIVE_HOURS:
        for pollutant in POLLUTANTS:
            label = (t + timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
            rows.append({"data": label, "kod_stacji": "DsWrocWybCon", "wskaznik": pollutant, "wartosc": 1.0})
    write_csv(root / "bronze/historic/gios/year=2026/data.csv", rows)

    readings: dict[str, list[tuple[str, float | None]]] = {}
    for pollutant in POLLUTANTS:
        readings[pollutant] = [(local_time(t).isoformat(), 1.0) for t in LIVE_HOURS]
    index_date = local_time(NOW).strftime("%Y-%m-%d %H:%M:%S")
    write_snapshot(root, "gios", NOW, {"stations": [gios_station("DsWrocWybCon", readings, index_date=index_date)]})


def write_imgw(root: Path) -> None:
    rows = []
    for t in ARCHIVE_HOURS:
        for name in IMGW_METEO_NAMES:
            rows.append({"kod_stacji": 351160425, "parametr": name, "data": t.strftime("%Y-%m-%d %H:%M:%S"), "wartosc": 1.0})
    write_csv(root / "bronze/historic/imgw/meteo/year=2026/data.csv", rows, delimiter=";")

    rows = []
    for t in ARCHIVE_HOURS:
        rows.append({"data_pomiaru": t.strftime("%Y-%m-%d"), "godzina_pomiaru": t.hour, "temperatura": 1.0, "predkosc_wiatru": 1.0,
                     "kierunek_wiatru": 1.0, "wilgotnosc_wzgledna": 1.0, "suma_opadu": 1.0, "cisnienie": 1.0})
    write_csv(root / "bronze/historic/imgw/synop/year=2026/s_t_424_2026.csv", rows)

    for t in LIVE_HOURS:
        meteo = imgw_meteo_reading({field: (1.0, t.replace(tzinfo=None)) for field in IMGW_METEO_FIELDS})
        synop = {"date": t.replace(hour=0, tzinfo=None).isoformat(), "hour": str(t.hour), "temperature": 1.0, "wind_speed": 1.0,
                 "wind_direction": 1.0, "relative_humidity": 1.0, "total_precipitation": 1.0, "atmospheric_pressure": 1.0}
        write_snapshot(root, "imgw", t + timedelta(minutes=5), {
            "meteo_stations": [{"id": 351160425, "reading": meteo}],
            "synop_stations": [{"id": 12424, "reading": synop}],
        })


def write_openmeteo(root: Path) -> None:
    rows = []
    for t in ARCHIVE_HOURS:
        rows.append({
            "time": t.strftime("%Y-%m-%dT%H:%M"), "temperature_2m": 1.0, "relative_humidity_2m": 1.0, "pressure_msl": 1.0,
            "precipitation": 1.0, "wind_speed_10m": 1.0, "wind_direction_10m": 1.0, "wind_gusts_10m": 1.0,
            "soil_temperature_0_to_7cm": 1.0, "cloud_cover": 1.0, "boundary_layer_height": 1.0, "boundary_layer_height_source": "era5",
            "pm10": 1.0, "pm2_5": 1.0, "nitrogen_dioxide": 1.0, "ozone": 1.0, "sulphur_dioxide": 1.0,
        })
    write_csv(root / "bronze/historic/openmeteo/year=2026/data.csv", rows)

    times = [NOW + timedelta(hours=h) for h in range(-3, 4)]
    current: dict = {"time": NOW.isoformat()}
    for field in OPENMETEO_WEATHER_FIELDS:
        if field != "soil_temperature":
            current[field] = 1.0
    write_snapshot(root, "openmeteo", NOW, {
        "weather": {"hourly_forecast": openmeteo_hourly(times, OPENMETEO_WEATHER_FIELDS, 1.0), "weather_current": current},
        "air_quality": {"hourly_air": openmeteo_hourly(times, OPENMETEO_AIR_FIELDS, 1.0)},
    })


@pytest.fixture(scope="session")
def pipeline_root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Every field the archiver saves, run through the whole pipeline the way `--local-dir` runs it."""
    root = tmp_path_factory.mktemp("data")
    write_gios(root)
    write_imgw(root)
    write_openmeteo(root)
    with patch.object(sys, "argv", ["lambda-weather-air-transformer", "--local-dir", str(root)]):
        main()
    return root
