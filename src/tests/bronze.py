import csv
import json
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path

import duckdb

IMGW_METEO_FIELDS = ["ground_temperature", "air_temperature", "wind_direction", "wind_avg_speed",
                     "wind_max_speed", "wind_max_speed_10min", "relative_humidity", "precipitation_10min"]
OPENMETEO_WEATHER_FIELDS = ["temperature", "relative_humidity", "atmospheric_pressure", "precipitation", "wind_speed",
                            "wind_direction", "wind_gusts", "soil_temperature", "cloud_cover", "boundary_layer_height"]
OPENMETEO_AIR_FIELDS = ["pm_10", "pm_25", "NO2", "O3", "SO2"]


def write_snapshot(root: Path, source: str, fetched_at: datetime, data: dict) -> None:
    path = root / f"bronze/{source}/date={fetched_at:%Y-%m-%d}/{fetched_at:%H-%M-%S}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"source": source, "fetched_at": fetched_at.isoformat(), **data}))


def write_csv(path: Path, rows: list[dict], delimiter: str = ",") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), delimiter=delimiter)
        writer.writeheader()
        writer.writerows(rows)


def write_silver(path: Path, rows: list[tuple[datetime, str, str, float]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("CREATE TABLE silver (measured_at TIMESTAMP, station_code VARCHAR, parameter VARCHAR, value DOUBLE)")
    con.executemany("INSERT INTO silver VALUES (?, ?, ?, ?)", rows)
    con.sql("SELECT * FROM silver").write_parquet(str(path))


def gios_station(station_code: str, readings: Mapping[str, Sequence[tuple[str, float | None]]], index_date: str | None = None) -> dict:
    sensors = []
    for indicator_code, values in readings.items():
        sensor_readings = []
        for date, value in values:
            sensor_readings.append({"date": date, "value": value})
        sensors.append({"indicator_code": indicator_code, "readings": sensor_readings})
    air_indexes: dict = {}
    for pollutant in ["pm_10", "pm_25", "NO2", "O3", "SO2"]:
        air_indexes[f"{pollutant}_index_reading"] = 1
        air_indexes[f"{pollutant}_index_reading_date"] = index_date
    return {"station_code": station_code, "sensors": sensors, "air_indexes": air_indexes}


def imgw_meteo_reading(values: dict[str, tuple[float, datetime]]) -> dict:
    reading: dict = {}
    for field in IMGW_METEO_FIELDS:
        value, date = values.get(field, (None, None))
        reading[field] = value
        reading[f"{field}_date"] = date.isoformat() if date else None
    return reading


def openmeteo_hourly(times: list[datetime], fields: list[str], value: float) -> dict:
    hourly: dict = {"time": [t.isoformat() for t in times]}
    for field in fields:
        hourly[field] = [value] * len(times)
    return hourly
