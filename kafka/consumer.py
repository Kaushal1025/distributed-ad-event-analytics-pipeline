import json
from kafka import KafkaConsumer


consumer = KafkaConsumer(
    "ad-events",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print("Listening for ad events...")

for message in consumer:
    event = message.value
    print(f"Received: {event}")