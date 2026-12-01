import argparse
import logging
from pathlib import Path

import duckdb

from lambda_weather_air_transformer.config import connect
from lambda_weather_air_transformer.gios import (
    save_gios_archive_to_parquet,
    save_gios_index_live_to_parquet,
    save_gios_live_to_parquet,
)
from lambda_weather_air_transformer.gold import (
    save_app_data_to_parquet,
    save_prediction_data_to_parquet,
    save_train_data_to_parquet,
    save_units_to_parquet,
)
from lambda_weather_air_transformer.imgw import (
    save_imgw_meteo_archive_to_parquet,
    save_imgw_meteo_live_to_parquet,
    save_imgw_synop_archive_to_parquet,
    save_imgw_synop_live_to_parquet,
)
from lambda_weather_air_transformer.openmeteo import (
    save_openmeteo_air_archive_to_parquet,
    save_openmeteo_air_live_to_parquet,
    save_openmeteo_current_live_to_parquet,
    save_openmeteo_weather_archive_to_parquet,
    save_openmeteo_weather_live_to_parquet,
)

logger = logging.getLogger(__name__)
logging.getLogger("lambda_weather_air_transformer").setLevel(logging.INFO)

def generate_silver_archive(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    try:
        save_gios_archive_to_parquet(s3_con, root)
        save_imgw_meteo_archive_to_parquet(s3_con, root)
        save_imgw_synop_archive_to_parquet(s3_con, root)
        save_openmeteo_weather_archive_to_parquet(s3_con, root)
        save_openmeteo_air_archive_to_parquet(s3_con, root)

    except Exception:
        logger.critical("Generating Silver archive failed", exc_info=True)

def generate_silver_live(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    try:
        save_gios_live_to_parquet(s3_con, root)
        save_imgw_meteo_live_to_parquet(s3_con, root)
        save_imgw_synop_live_to_parquet(s3_con, root)
        save_openmeteo_weather_live_to_parquet(s3_con, root)
        save_openmeteo_air_live_to_parquet(s3_con, root)
        save_gios_index_live_to_parquet(s3_con, root)
        save_openmeteo_current_live_to_parquet(s3_con, root)

    except Exception:
        logger.critical("Generating Silver live failed", exc_info=True)

def generate_silver(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    generate_silver_archive(s3_con, root)
    generate_silver_live(s3_con, root)

def generate_gold_dataset(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    try:
        save_train_data_to_parquet(s3_con, root)
    except Exception:
        logger.critical("Generating Gold dataset failed", exc_info=True)

def generate_gold_current_data(s3_con: duckdb.DuckDBPyConnection, root: str) -> None:
    try:
        save_prediction_data_to_parquet(s3_con, root)
    except Exception:
        logger.critical("Generating Gold prediction data failed", exc_info=True)
    try:
        save_app_data_to_parquet(s3_con, root)
    except Exception:
        logger.critical("Generating Gold app data failed", exc_info=True)
    try:
        save_units_to_parquet(s3_con, root)
    except Exception:
        logger.critical("Generating Gold units failed", exc_info=True)

def main():
    parser = argparse.ArgumentParser(description="Transform weather and air quality data from bronze to silver and gold, on S3 or in a local folder")

    parser.add_argument("--just_silver", action="store_true", help="Regenerate just silver stage")
    parser.add_argument("--just_gold", action="store_true", help="Regenerate just gold stage")
    parser.add_argument("--current_data", action="store_true", help="Regenerate just prediction and app data")
    output = parser.add_mutually_exclusive_group(required=True)
    output.add_argument("--bucket", help="S3 bucket with the bronze data, silver and gold are saved there too")
    output.add_argument("--local-dir", type=Path, help="local folder with the bronze data (the archiver's --local-dir), no AWS needed")
    parser.add_argument("--debug", action="store_true", help="show debug logs")

    args = parser.parse_args()
    logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if args.debug:
        logging.getLogger("lambda_weather_air_transformer").setLevel(logging.DEBUG)

    root = f"s3://{args.bucket}" if args.bucket else str(args.local_dir)
    s3_con = connect(root)

    if args.just_silver and not args.just_gold:
        generate_silver(s3_con, root)

    if args.just_gold and not args.just_silver:
        generate_gold_dataset(s3_con, root)
        generate_gold_current_data(s3_con, root)

    if args.current_data:
        generate_silver_live(s3_con, root)
        generate_gold_current_data(s3_con, root)

    if not args.just_gold and not args.just_silver and not args.current_data:
        generate_silver(s3_con, root)
        generate_gold_dataset(s3_con, root)
        generate_gold_current_data(s3_con, root)

    if args.just_silver and args.just_gold:
        logger.error("Specifing just silver or just gold blocks the other one. To regenrate both silver and gold so not include any additonal flags. Both is the default")


def lambda_handler(event, context):
    root = f"s3://{event['bucket']}"
    s3_con = connect(root)

    if "silver" in event["targets"]:
        generate_silver(s3_con, root)

    if "gold_dataset" in event["targets"]:
        generate_silver_live(s3_con, root)
        generate_gold_dataset(s3_con, root)

    if "gold_current_data" in event["targets"]:
        generate_silver_live(s3_con, root)
        generate_gold_current_data(s3_con, root)

if __name__ == "__main__":
    main()
