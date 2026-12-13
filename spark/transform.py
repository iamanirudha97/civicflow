from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql import functions as F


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