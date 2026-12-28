from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def complaints_by_type(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("created_date", "complaint_type")
        .agg(F.count("*").alias("request_count"))
    )


def complaints_by_agency(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("created_date", "agency")
        .agg(F.count("*").alias("request_count"))
    )


def complaints_by_borough(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("created_date", "borough")
        .agg(F.count("*").alias("request_count"))
    )



def resolution_by_type(df: DataFrame) -> DataFrame:
    return (
        df.filter(
            (F.col("status") == "CLOSED")
            & F.col("resolution_hours").isNotNull()
        )
        .groupBy("created_date", "complaint_type")
        .agg(
            # Rounded: float sums vary in the last digits between runs.
            F.round(F.avg("resolution_hours"), 2).alias("avg_resolution_hours"),
            F.percentile_approx(
                "resolution_hours", 0.5
            ).alias("median_resolution_hours"),
            F.percentile_approx(
                "resolution_hours", 0.9
            ).alias("p90_resolution_hours"),
        )
    )


def resolution_by_agency(df: DataFrame) -> DataFrame:
    return (
        df.filter(
            (F.col("status") == "CLOSED")
            & F.col("resolution_hours").isNotNull()
        )
        .groupBy("created_date", "agency")
        .agg(
            # Rounded: float sums vary in the last digits between runs.
            F.round(F.avg("resolution_hours"), 2).alias("avg_resolution_hours"),
            F.percentile_approx(
                "resolution_hours", 0.5
            ).alias("median_resolution_hours"),
            F.percentile_approx(
                "resolution_hours", 0.9
            ).alias("p90_resolution_hours"),
        )
    )


def status_mix(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("created_date", "borough")
        .agg(
            F.count("*").alias("total_requests"),
            F.count(
                F.when(F.col("status") == "CLOSED", 1)
            ).alias("closed_requests"),
            F.count(
                F.when(
                    F.col("status").isin(
                        "OPEN", "IN PROGRESS", "PENDING",
                        "ASSIGNED", "STARTED"
                    ),
                    1
                )
            ).alias("open_requests"),
        )
        .withColumn(
            "unknown_requests",
            F.col("total_requests")
            - F.col("closed_requests")
            - F.col("open_requests")
        )
    )


def daily_volume_trend(df: DataFrame) -> DataFrame:
    daily_df = (
        df.groupBy("created_date")
        .agg(F.count("*").alias("request_count"))
    )

    rolling_window = (
        Window.orderBy(F.unix_date("created_date"))
        .rangeBetween(-6, 0)
    )

    return (
        daily_df
        .withColumn(
            "rolling_avg_7d",
            F.avg("request_count").over(rolling_window)
        )
        .withColumn(
            "days_in_window",
            F.count("*").over(rolling_window)
        )
    )


def top_complaints_by_borough(df: DataFrame) -> DataFrame:
    complaint_counts = (
        df.groupBy(
            "created_date",
            "borough",
            "complaint_type"
        )
        .agg(F.count("*").alias("request_count"))
    )

    ranking_window = (
        Window.partitionBy("created_date", "borough")
        .orderBy(
            F.desc("request_count"),
            F.asc("complaint_type")
        )
    )

    return (
        complaint_counts
        .withColumn(
            "rank",
            F.row_number().over(ranking_window)
        )
        .filter(F.col("rank") <= 5)
    )

#gold writer
def write_gold_data(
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