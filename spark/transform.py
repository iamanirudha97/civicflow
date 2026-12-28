import argparse
from datetime import date, timedelta

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql import functions as F

from aggregate import (
    complaints_by_type,
    complaints_by_agency,
    complaints_by_borough,
    resolution_by_type,
    resolution_by_agency,
    status_mix,
    top_complaints_by_borough,
    daily_volume_trend,
    write_gold_data,
)


RAW_SCHEMA = StructType([
    StructField("unique_key", StringType(), True),
    StructField("created_date", StringType(), True),
    StructField("closed_date", StringType(), True),
    StructField("agency", StringType(), True),
    StructField("complaint_type", StringType(), True),
    StructField("descriptor", StringType(), True),
    StructField("borough", StringType(), True),
    StructField("status", StringType(), True),
    StructField("resolution_description", StringType(), True),
    StructField("open_data_channel_type", StringType(), True),
    StructField("latitude", StringType(), True),
    StructField("longitude", StringType(), True),
])


def read_raw_data(
    spark: SparkSession,
    input_path: str
) -> DataFrame:
    return (
        spark.read
        .schema(RAW_SCHEMA)
        .option("mode", "FAILFAST")
        .json(input_path)
    )

def validate_mandatory_fields(df: DataFrame) -> DataFrame:
    return df.filter(
        F.col("unique_key").isNotNull()
        & (F.trim(F.col("unique_key")) != "")
        & F.col("created_date").isNotNull()
        & (F.trim(F.col("created_date")) != "")
    )

def convert_timestamps(df: DataFrame) -> DataFrame:
    return (
        df.withColumn(
            "invalid_closed_date",
            F.col("closed_date").isNotNull()
            & F.try_to_timestamp("closed_date").isNull()
        )
        .withColumn(
            "created_date",
            F.try_to_timestamp("created_date")
        )
        .withColumn(
            "closed_date",
            F.try_to_timestamp("closed_date")
        )
        .filter(F.col("created_date").isNotNull())
    )

def convert_coordinates(df: DataFrame) -> DataFrame:
    for column in ["latitude", "longitude"]:
        limit = 90 if column == "latitude" else 180
        numeric_value = F.expr(f"try_cast({column} AS DOUBLE)")

        df = (
            df.withColumn(
                f"invalid_{column}",
                F.col(column).isNotNull()
                & (
                    numeric_value.isNull()
                    | ~numeric_value.between(-limit, limit)
                )
            )
            .withColumn(
                column,
                F.when(
                    numeric_value.between(-limit, limit),
                    numeric_value
                )
            )
        )

    return df


def clean_raw_data(df: DataFrame) -> DataFrame:
    df = validate_mandatory_fields(df)
    df = convert_timestamps(df)
    df = convert_coordinates(df)

    return df


def deduplicate_records(df: DataFrame) -> DataFrame:
    deduplicated_df = df.distinct()

    conflicting_keys = (
        deduplicated_df
        .groupBy("unique_key")
        .count()
        .filter(F.col("count") > 1)
    )

    if conflicting_keys.limit(1).count() > 0:
        raise ValueError(
            "Conflicting records found for the same unique_key"
        )

    return deduplicated_df


def normalize_categories(df: DataFrame) -> DataFrame:
    uppercase_columns = [
        "agency",
        "borough",
        "status",
        "complaint_type",
        "open_data_channel_type"
    ]

    for column in uppercase_columns:
        df = df.withColumn(
            column,
            F.upper(F.trim(F.col(column)))
        )

    df = df.withColumn(
        "descriptor",
        F.trim(F.col("descriptor"))
    )

    return df


def transform_raw_data(df: DataFrame) -> DataFrame:
    df = clean_raw_data(df)
    df = normalize_categories(df)
    df = deduplicate_records(df)
    df = calculate_resolution_time(df)

    return df


def calculate_resolution_time(df: DataFrame) -> DataFrame:
    duration_hours = (
        F.unix_micros("closed_date") -
        F.unix_micros("created_date")
    ) / 3_600_000_000

    return (
        df.withColumn(
            "negative_resolution_time",
            F.coalesce(duration_hours < 0, F.lit(False))
        )
        .withColumn(
            "closed_without_closed_date",
            F.coalesce(
                (F.col("status") == "CLOSED")
                & F.col("closed_date").isNull(),
                F.lit(False)
            )
        )
        .withColumn(
            "resolution_hours",
            F.when(
                (F.col("status") == "CLOSED")
                & (duration_hours >= 0),
                duration_hours
            )
        )
    )


def prepare_silver_data(df: DataFrame) -> DataFrame:
    return (
        df.withColumnRenamed(
            "created_date", "created_timestamp"
        )
        .withColumn(
            "created_date",
            F.to_date("created_timestamp")
        )
    )


def write_silver_data(
    df: DataFrame,
    output_path: str
) -> None:
    (
        df.write
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .option("compression", "snappy")
        .partitionBy("created_date")
        .parquet(output_path)
    )

# ---------------------------------------------------------------------------
# EMR Serverless entry point
# ---------------------------------------------------------------------------

# Gold datasets that depend only on their own day.
DAILY_GOLD = {
    "complaints_by_type": complaints_by_type,
    "complaints_by_agency": complaints_by_agency,
    "complaints_by_borough": complaints_by_borough,
    "resolution_by_type": resolution_by_type,
    "resolution_by_agency": resolution_by_agency,
    "status_mix": status_mix,
    "top_complaints_by_borough": top_complaints_by_borough,
}

TREND_WINDOW_DAYS = 7


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("civicflow-nyc311-transform")
        # NYC 311 timestamps carry no zone; they are New York local time.
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def process_silver(
    spark: SparkSession,
    day: date,
    raw_prefix: str,
    curated_path: str
) -> None:
    raw_path = f"{raw_prefix.rstrip('/')}/dt={day.isoformat()}/"
    raw_df = read_raw_data(spark, raw_path)

    if raw_df.limit(1).count() == 0:
        raise ValueError(f"No raw records for {day} at {raw_path}")

    silver_df = prepare_silver_data(transform_raw_data(raw_df))
    write_silver_data(silver_df, curated_path)


def write_daily_gold(
    spark: SparkSession,
    days: list[date],
    curated_path: str,
    gold_path: str
) -> None:
    silver_df = (
        spark.read.parquet(curated_path)
        .where(F.col("created_date").isin(days))
    )

    for name, build in DAILY_GOLD.items():
        write_gold_data(build(silver_df), f"{gold_path.rstrip('/')}/{name}")


def write_volume_trend(
    spark: SparkSession,
    days: list[date],
    curated_path: str,
    gold_path: str
) -> None:
    """Recompute the rolling trend for every date the processed days affect.

    Day D sits in the windows of D..D+6, so all of those are rewritten,
    using Silver from D-6..D+6. Whatever order days are processed in, the
    last write for each date sees every day that exists, so the results
    converge to the same values as a full in-order run.
    """

    reach = TREND_WINDOW_DAYS - 1

    affected = sorted({
        day + timedelta(days=offset)
        for day in days
        for offset in range(reach + 1)
    })

    silver_df = (
        spark.read.parquet(curated_path)
        .where(
            F.col("created_date").between(
                min(days) - timedelta(days=reach),
                max(days) + timedelta(days=reach)
            )
        )
    )

    trend_df = (
        daily_volume_trend(silver_df)
        .where(F.col("created_date").isin(affected))
    )

    write_gold_data(
        trend_df,
        f"{gold_path.rstrip('/')}/daily_volume_trend"
    )


def run(
    spark: SparkSession,
    days: list[date],
    raw_prefix: str,
    curated_path: str,
    gold_path: str
) -> None:
    for day in days:
        process_silver(spark, day, raw_prefix, curated_path)

    write_daily_gold(spark, days, curated_path, gold_path)
    write_volume_trend(spark, days, curated_path, gold_path)


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="NYC 311 raw -> curated (silver) -> gold"
    )
    parser.add_argument(
        "--dates", required=True,
        help="Comma-separated partition dates, e.g. 2024-01-01 or 2024-01-01,2024-01-02"
    )
    parser.add_argument("--raw", required=True, help="Raw prefix, e.g. s3://bucket/nyc311/raw/")
    parser.add_argument("--curated", required=True, help="Curated root, e.g. s3://bucket/nyc311/curated/")
    parser.add_argument("--gold", required=True, help="Gold root, e.g. s3://bucket/nyc311/gold/")
    return parser.parse_args(argv)


def main(argv=None) -> None:
    args = parse_args(argv)

    days = sorted({
        date.fromisoformat(value.strip())
        for value in args.dates.split(",")
        if value.strip()
    })

    spark = build_spark()

    try:
        run(spark, days, args.raw, args.curated, args.gold)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
