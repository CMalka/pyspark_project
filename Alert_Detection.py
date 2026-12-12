import os
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

APP_NAME = "AlertDetection"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC = "samples-enriched"
OUTPUT_TOPIC = "alert-data"
CHECKPOINT_DIR = "checkpoints/alert_detection"

REQUIRE_ALL_CONDITIONS = False

ENRICHED_SCHEMA = StructType([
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

def main() -> None:
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), ENRICHED_SCHEMA).alias("event"))
        .select("event.*")
    )

    is_speeding = F.col("speed") > 120
    is_wrong_gear = F.col("expected_gear") != F.col("gear")
    is_high_rpm = F.col("rpm") > 6000

    if REQUIRE_ALL_CONDITIONS:
        is_alert = is_speeding & is_wrong_gear & is_high_rpm
    else:
        is_alert = is_speeding | is_wrong_gear | is_high_rpm

    alerts = events.filter(is_alert)

    query = (
        alerts.select(
            F.col("car_id").cast("string").alias("key"),
            F.to_json(F.struct(*alerts.columns)).alias("value"),
        )
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("topic", OUTPUT_TOPIC)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .outputMode("append")
        .start()
    )

    print(f"{APP_NAME}: {INPUT_TOPIC} -> {OUTPUT_TOPIC} on {BOOTSTRAP_SERVERS}")
    query.awaitTermination()

spark.stop()  
if __name__ == "__main__":
    main()