import json
import os
from datetime import datetime

from dotenv import load_dotenv
from kafka import KafkaConsumer
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..")
)

load_dotenv(os.path.join(ROOT, ".env"))

connection_url = URL.create(
    drivername="mysql+pymysql",
    username=os.getenv("MYSQL_USER"),
    password=os.getenv("MYSQL_PASSWORD"),
    host=os.getenv("MYSQL_HOST"),
    port=int(os.getenv("MYSQL_PORT")),
    database=os.getenv("MYSQL_DATABASE"),
)

engine = create_engine(connection_url)

consumer = KafkaConsumer(
    "machine-sensor-events",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    group_id="machineguard20-mysql-consumer"
)

insert_query = text("""
    INSERT INTO machine_sensor_events (
        machine_id,
        machine_type,
        air_temperature,
        process_temperature,
        rotational_speed,
        torque,
        tool_wear,
        event_timestamp
    )
    VALUES (
        :machine_id,
        :machine_type,
        :air_temperature,
        :process_temperature,
        :rotational_speed,
        :torque,
        :tool_wear,
        :event_timestamp
    )
""")

print("MachineGuard 2.0 - Kafka Consumer Started")
print("Waiting for sensor events...\n")

try:
    for message in consumer:
        event = message.value

        timestamp = datetime.fromisoformat(
            event["event_timestamp"]
        ).replace(tzinfo=None)

        record = {
            "machine_id": event["machine_id"],
            "machine_type": event["machine_type"],
            "air_temperature": event["air_temperature"],
            "process_temperature": event["process_temperature"],
            "rotational_speed": event["rotational_speed"],
            "torque": event["torque"],
            "tool_wear": event["tool_wear"],
            "event_timestamp": timestamp,
        }

        with engine.begin() as connection:
            connection.execute(insert_query, record)

        consumer.commit()

        print(
            f"Stored event | Machine ID: {event['machine_id']} "
            f"| Type: {event['machine_type']}"
        )

except KeyboardInterrupt:
    print("\nConsumer stopped.")

finally:
    consumer.close()
    engine.dispose()