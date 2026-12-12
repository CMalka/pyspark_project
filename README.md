# pyspark_project
built with PySpark and Kafka
The exercise is a small real-time pipeline for car sensor data, built with PySpark and Kafka. It has five parts, each feeding the next:

Generate the cars (cars.py). Creates 20 cars and saves them as a parquet file. Each car has a unique 7-digit car_id, a 9-digit driver_id, and a model_id and color_id from 1 to 7. This is the reference data the later steps join against.
Generate sensor events (data_generator.py). In a while True loop with a 1-second sleep, it creates one JSON event per car: a unique event_id, the current time, speed (0–200), rpm (0–8000) and gear (1–7). The task says these events feed the sensors-sample topic. My version still writes them to a folder, so it needs a change to send them to Kafka.
DataEnrichment (sensors-sample → samples-enriched). A streaming job that adds to each event the car's driver_id, brand_name, model_name and color_name, by joining with the cars table and the model and color lookups. It also adds expected_gear = round(speed / 30).
AlertDetection (samples-enriched → alert-data). A streaming job that keeps only alert rows: speed over 120, gear different from the expected gear, or RPM over 6000.
AlertCounter (anomaly-alerts + alert-data → console). A streaming job that every 10 seconds prints totals over the last 15 minutes: the number of alerts, how many were black, white or silver cars, and the highest speed, gear and RPM.
