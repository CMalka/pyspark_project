import random
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

NUM_CARS = 20
CARS_PATH = "output/cars.parquet"
CAR_MODELS_PATH = "output/car_models.parquet"
CAR_COLORS_PATH = "output/car_colors.parquet"

def model_creation(spark: SparkSession) -> None:
    car_models = spark.createDataFrame(
        [
            (1, "Mazda", "3"),
            (2, "Mazda", "6"),
            (3, "Toyota", "Corolla"),
            (4, "Hyundai", "i20"),
            (5, "Kia", "Sportage"),
            (6, "Kia", "Rio"),
            (7, "Kia", "Picanto"),
        ],
        StructType([
            StructField("model_id", IntegerType(), nullable=False),
            StructField("car_brand", StringType(), nullable=False),
            StructField("car_model", StringType(), nullable=False),
        ]),
    )
    car_colors = spark.createDataFrame(
        [(1, "Black"), (2, "Red"), (3, "Gray"), (4, "White"), (5, "Green"), (6, "Blue"), (7, "Pink")],
        StructType([
            StructField("color_id", IntegerType(), nullable=False),
            StructField("color_name", StringType(), nullable=False),
        ]),
    )

    car_models.write.mode("overwrite").parquet(CAR_MODELS_PATH)
    car_colors.write.mode("overwrite").parquet(CAR_COLORS_PATH)
    car_models.show()
    car_colors.show()
    print(f"Saved car models to {CAR_MODELS_PATH} and car colors to {CAR_COLORS_PATH}")


def generate_cars(num_cars: int) -> list[tuple[int, int, int, int]]:
    car_ids = random.sample(range(1_000_000, 10_000_000), num_cars)  
    return [
        (
            car_id,
            random.randint(100_000_000, 999_999_999),  
            random.randint(1, 7),                      
            random.randint(1, 7),                      
        )
        for car_id in car_ids
    ]

def cars_generator(spark: SparkSession) -> None:
    """20 cars with a unique car_id."""
    schema = StructType([
        StructField("car_id", IntegerType(), nullable=False),
        StructField("driver_id", LongType(), nullable=False),
        StructField("model_id", IntegerType(), nullable=False),
        StructField("color_id", IntegerType(), nullable=False),
    ])
    df = spark.createDataFrame(generate_cars(NUM_CARS), schema=schema)

    assert df.select("car_id").distinct().count() == NUM_CARS, "Duplicate car_id found"
    df.show(NUM_CARS, truncate=False)
    df.write.mode("overwrite").parquet(CARS_PATH)
    print(f"Saved {NUM_CARS} cars to {CARS_PATH}")


def main() -> None:
    spark = SparkSession.builder.appName("CarsGenerator").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    model_creation(spark)   
    cars_generator(spark)

    spark.stop()


if __name__ == "__main__":
    main()