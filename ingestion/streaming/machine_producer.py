import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "machine-sensor-events"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
    retries=5
)

print("MachineGuard 2.0 - Kafka Producer Started")
print("Publishing machine sensor events...")
print("Press CTRL+C to stop.\n")

try:
    while True:
        event = {
            "machine_id": random.randint(1, 100),
            "machine_type": random.choice(["L", "M", "H"]),
            "air_temperature": round(random.uniform(295, 305), 2),
            "process_temperature": round(random.uniform(305, 315), 2),
            "rotational_speed": random.randint(1200, 2500),
            "torque": round(random.uniform(20, 60), 2),
            "tool_wear": random.randint(0, 250),
            "event_timestamp": datetime.now(timezone.utc).isoformat()
        }

        producer.send(TOPIC_NAME, value=event)
        producer.flush()

        print("Published:", event)

        time.sleep(2)

except KeyboardInterrupt:
    print("\nProducer stopped.")

finally:
    producer.close()