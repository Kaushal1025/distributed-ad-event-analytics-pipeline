import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer


producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

campaign_ids = [f"camp_{i}" for i in range(1, 11)]
event_types = ["impression", "click", "conversion"]
audience_segments = ["sports", "fashion", "tech", "gaming", "finance"]


def generate_event():
    return {
        "timestamp": datetime.now().isoformat(),
        "campaign_id": random.choice(campaign_ids),
        "user_id": f"user_{random.randint(1, 50000)}",
        "event_type": random.choices(
            event_types,
            weights=[0.80, 0.15, 0.05],
            k=1
        )[0],
        "audience_segment": random.choice(audience_segments)
    }


while True:
    event = generate_event()
    producer.send("ad-events", event)
    print(f"Sent: {event}")
    time.sleep(1)