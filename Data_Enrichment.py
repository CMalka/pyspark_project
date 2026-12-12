import json
import os
import random
import time
import uuid
from datetime import datetime

from pyspark.sql import SparkSession

CARS_PATH = "output/cars.parquet"      
EVENTS_DIR = "output/car_events"       


def load_car_ids(spark: SparkSession) -> list[int]:
    rows = spark.read.parquet(CARS_PATH).select("car_id").collect()
    return [row.car_id for row in rows]


def generate_event(car_id: int) -> dict:
    return {
        "event_id": str(uuid.uuid4()),                              
        "event_time": datetime.now().isoformat(timespec="milliseconds"),
        "car_id": car_id,
        "speed": random.randint(0, 200),
        "rpm": random.randint(0, 8000),
        "gear": random.randint(1, 7),
    }


def write_events(events: list[dict]) -> str:
    os.makedirs(EVENTS_DIR, exist_ok=True)
    file_name = f"events_{datetime.now():%Y%m%d_%H%M%S_%f}.json"
    final_path = os.path.join(EVENTS_DIR, file_name)
    tmp_path = os.path.join(EVENTS_DIR, f".{file_name}.tmp")

    with open(tmp_path, "w") as f:
        for event in events:
            f.write(json.dumps(event) + "\n")

    os.replace(tmp_path, final_path)
    return final_path


def main() -> None:
    spark = SparkSession.builder.appName("GenerateCarEvents").getOrCreate()
    car_ids = load_car_ids(spark)
    spark.stop()  

    print(f"Loaded {len(car_ids)} cars. Writing events to {EVENTS_DIR} (Ctrl+C to stop)")

    try:
        while True:
            events = [generate_event(car_id) for car_id in car_ids]
            path = write_events(events)
            print(f"{datetime.now():%H:%M:%S} wrote {len(events)} events -> {path}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopped.")

spark.stop()  
if __name__ == "__main__":
    main()