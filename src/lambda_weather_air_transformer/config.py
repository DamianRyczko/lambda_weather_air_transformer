from pathlib import Path

import duckdb

GIOS_BRONZE = "bronze/gios/**/*.json"
GIOS_BRONZE_ARCHIVE = "bronze/historic/gios/**/*.csv"
GIOS_SILVER_ARCHIVE = "silver/gios/source=archive/data.parquet"
GIOS_SILVER_LIVE = "silver/gios/source=live/data.parquet"
GIOS_SILVER_ALL = "silver/gios/*/*.parquet"
GIOS_INDEX_SILVER_LIVE = "silver/gios/index/source=live/data.parquet"
GIOS_INDEX_SILVER_ALL = "silver/gios/index/*/*.parquet"

IMGW_BRONZE = "bronze/imgw/**/*.json"
IMGW_BRONZE_METEO_ARCHIVE = "bronze/historic/imgw/meteo/**/*.csv"
IMGW_BRONZE_SYNOP_ARCHIVE = "bronze/historic/imgw/synop/**/s_t_*.csv"
IMGW_METEO_SILVER_ARCHIVE = "silver/imgw/meteo/source=archive/data.parquet"
IMGW_METEO_SILVER_LIVE = "silver/imgw/meteo/source=live/data.parquet"
IMGW_METEO_SILVER_ALL = "silver/imgw/meteo/*/*.parquet"
IMGW_SYNOP_SILVER_ARCHIVE = "silver/imgw/synop/source=archive/data.parquet"
IMGW_SYNOP_SILVER_LIVE = "silver/imgw/synop/source=live/data.parquet"
IMGW_SYNOP_SILVER_ALL = "silver/imgw/synop/*/*.parquet"

OPENMETEO_BRONZE = "bronze/openmeteo/**/*.json"
OPENMETEO_BRONZE_ARCHIVE = "bronze/historic/openmeteo/**/*.csv"
OPENMETEO_AIR_SILVER_ARCHIVE = "silver/open_meteo/air/source=archive/data.parquet"
OPENMETEO_AIR_SILVER_LIVE = "silver/open_meteo/air/source=live/data.parquet"
OPENMETEO_AIR_SILVER_ALL = "silver/open_meteo/air/*/*.parquet"
OPENMETEO_WEATHER_SILVER_ARCHIVE = "silver/open_meteo/weather/source=archive/data.parquet"
OPENMETEO_WEATHER_SILVER_LIVE = "silver/open_meteo/weather/source=live/data.parquet"
OPENMETEO_WEATHER_SILVER_ALL = "silver/open_meteo/weather/*/*.parquet"
OPENMETEO_CURRENT_SILVER_LIVE = "silver/open_meteo/current/source=live/data.parquet"
OPENMETEO_CURRENT_SILVER_ALL = "silver/open_meteo/current/*/*.parquet"

GOLD = "gold/train_dataset.parquet"
GOLD_PREDICTION = "gold/prediction_data.parquet"
GOLD_APP = "gold/app_data.parquet"
GOLD_UNITS = "gold/units.parquet"
PREDICTION_DAYS = 15


UNITS = {
    "PM10": "µg/m³",
    "PM2.5": "µg/m³",
    "NO2": "µg/m³",
    "O3": "µg/m³",
    "SO2": "µg/m³",
    "air_temperature": "°C",
    "ground_temperature": "°C",
    "soil_temperature": "°C",
    "relative_humidity": "%",
    "atmospheric_pressure": "hPa",
    "precipitation": "mm",
    "precipitation_10min": "mm",
    "total_precipitation": "mm",
    "wind_speed": "m/s",
    "wind_max_speed": "m/s",
    "wind_max_speed_10min": "m/s",
    "wind_gusts": "m/s",
    "wind_direction": "°",
    "cloud_cover": "%",
    "boundary_layer_height": "m",
}
GIOS_INDEX_UNIT = "index 0-5"


def connect(root: str) -> duckdb.DuckDBPyConnection:
    s3_con = duckdb.connect(config={"home_directory": "/tmp"})
    if root.startswith("s3://"):
        s3_con.sql("CREATE SECRET (TYPE s3, PROVIDER credential_chain, CHAIN 'env;config', VALIDATION 'none', REGION 'eu-north-1')")
    s3_con.execute("CREATE TABLE units (parameter VARCHAR, unit VARCHAR)")
    s3_con.executemany("INSERT INTO units VALUES (?, ?)", list(UNITS.items()))
    return s3_con


def write_parquet(relation: duckdb.DuckDBPyRelation, path: str) -> None:
    if not path.startswith("s3://"):
        Path(path).parent.mkdir(parents=True, exist_ok=True) 
    relation.write_parquet(path, compression="zstd")
