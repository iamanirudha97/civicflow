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