import os
from datetime import datetime

import pyspark
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

APP_NAME = "AlertCounter"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPICS = "anomaly-alerts,alert-data"
CHECKPOINT_DIR = "checkpoints/alert_counter"

WINDOW_DURATION = "15 minutes"
SLIDE_DURATION = "1 minute"
TRIGGER_INTERVAL = "10 seconds"

ALERT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_time", StringType()),
    StructField("car_id", IntegerType()),
    StructField("speed", IntegerType()),
    StructField("rpm", IntegerType()),
    StructField("gear", IntegerType()),
    StructField("driver_id", LongType()),
    StructField("brand_name", StringType()),
    StructField("model_name", StringType()),
    StructField("color_name", StringType()),
    StructField("expected_gear", IntegerType()),
])


def create_spark() -> SparkSession:
    spark_version = pyspark.__version__
    scala_version = "2.13" if int(spark_version.split(".")[0]) >= 4 else "2.12"
    kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{spark_version}"

    return (
        SparkSession.builder.appName(APP_NAME)
        .config("spark.jars.packages", kafka_package)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def count_color(color: str):
    return F.sum(F.when(F.lower(F.col("color_name")) == color, 1).otherwise(0))


def print_current_window(batch_df: DataFrame, batch_id: int) -> None:
    now = datetime.now()
    current = (
        batch_df.filter((F.col("window.start") <= F.lit(now)) & (F.col("window.end") > F.lit(now)))
        .orderBy(F.col("window.start").desc())
        .limit(1)
        .collect()
    )
    if not current:
        return

    row = current[0]
    print(f"\n=== Alerts {row.window.start:%H:%M:%S} - {now:%H:%M:%S} (batch {batch_id}) ===")
    batch_df.sparkSession.createDataFrame([row]).drop("window").show(truncate=False)


def main() -> None:
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    alerts = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPICS)
        .option("startingOffsets", "latest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), ALERT_SCHEMA).alias("event"))
        .select("event.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )

    counts = (
        alerts.withWatermark("event_time", WINDOW_DURATION)
        .groupBy(F.window("event_time", WINDOW_DURATION, SLIDE_DURATION))
        .agg(
            F.count(F.lit(1)).alias("num_of_rows"),
            count_color("black").alias("num_of_black"),
            count_color("white").alias("num_of_white"),
            count_color("silver").alias("num_of_silver"),
            F.max("speed").alias("maximum_speed"),
            F.max("gear").alias("maximum_gear"),
            F.max("rpm").alias("maximum_rpm"),
        )
    )

    query = (
        counts.writeStream.outputMode("update")
        .foreachBatch(print_current_window)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    print(f"{APP_NAME}: {INPUT_TOPICS} -> console, every {TRIGGER_INTERVAL}")
    query.awaitTermination()


if __name__ == "__main__":
    main()