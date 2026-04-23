import csv
import random
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()

OUTPUT_FILE = "data/ad_events.csv"
NUM_ROWS = 100000

campaign_ids = [f"camp_{i}" for i in range(1, 11)]
ad_ids = [f"ad_{i}" for i in range(1, 51)]
device_types = ["mobile", "desktop", "tablet"]
regions = ["US", "CA", "UK", "IN", "DE"]
audience_segments = ["sports", "fashion", "tech", "gaming", "finance"]
event_types = ["impression", "click"]

start_time = datetime(2026, 3, 1)


def generate_row():
    event_time = start_time + timedelta(seconds=random.randint(0, 60 * 60 * 24 * 30))

    return [
        fake.uuid4(),
        event_time.isoformat(),
        random.choice(campaign_ids),
        random.choice(ad_ids),
        f"user_{random.randint(1, 50000)}",
        random.choice(device_types),
        random.choice(regions),
        random.choice(audience_segments),
        random.choices(event_types, weights=[0.9, 0.1], k=1)[0]
    ]


def main():
    header = [
        "event_id",
        "timestamp",
        "campaign_id",
        "ad_id",
        "user_id",
        "device_type",
        "region",
        "audience_segment",
        "event_type"
    ]

    with open(OUTPUT_FILE, "w", newline="") as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(header)

        for _ in range(NUM_ROWS):
            writer.writerow(generate_row())

    print(f"Generated {NUM_ROWS} rows in {OUTPUT_FILE}")


if __name__ == "__main__":
    main()