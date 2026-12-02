 
import json
import os

import psycopg2
from dotenv import load_dotenv
from kafka import KafkaConsumer

# Load environment variables from the .env file
load_dotenv()

# Get PostgreSQL password
db_password = os.getenv("DB_PASSWORD")

if not db_password:
    raise ValueError(
        "DB_PASSWORD not found. Please check your .env file."
    )

# Connect to PostgreSQL
try:
    conn = psycopg2.connect(
        host="localhost",
        database="atmosync_db",
        user="postgres",
        password=db_password,
        port="5432"
    )

    cursor = conn.cursor()
    print("Connected to PostgreSQL successfully!")

except psycopg2.Error as error:
    print("PostgreSQL connection failed:", error)
    raise

# Connect to Kafka
try:
    consumer = KafkaConsumer(
        "container-sensor-data",
        bootstrap_servers="localhost:9092",
        value_deserializer=lambda data: json.loads(data.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="atmosync-postgres-consumer"
    )

    print("AtmoSync Kafka Consumer Started!")
    print("Waiting for sensor readings...")

    # Read messages and save them to PostgreSQL
    for message in consumer:
        data = message.value

        cursor.execute(
            """
            INSERT INTO sensor_readings
            (
                container_id,
                recorded_at,
                temperature_c,
                humidity_percent,
                vibration_g
            )
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                data["container_id"],
                data["timestamp"],
                data["temperature_c"],
                data["humidity_percent"],
                data["vibration_g"]
            )
        )

        conn.commit()
        print("Saved to PostgreSQL:", data)

except KeyboardInterrupt:
    print("\nConsumer stopped by user.")

except Exception as error:
    conn.rollback()
    print("Consumer error:", error)

finally:
    if "consumer" in locals():
        consumer.close()

    if "cursor" in locals():
        cursor.close()

    if "conn" in locals():
        conn.close()

    print("Database connection closed.")
