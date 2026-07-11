"""
Simulated e-commerce event producer.

Generates a continuous stream of 'product_clicked' and 'order_placed'
events and publishes them as JSON to a Kafka topic, mimicking live
traffic on an online store (paired conceptually with the
serene-market-flow front-end project).
"""

import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from faker import Faker

fake = Faker()

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "ecommerce_events")
EVENTS_PER_SECOND = float(os.environ.get("EVENTS_PER_SECOND", "5"))

CATEGORIES = [
    "electronics", "home_and_kitchen", "fashion",
    "beauty", "sports", "books", "toys", "groceries",
]

# event_type -> relative weight (clicks are far more common than orders)
EVENT_WEIGHTS = {"product_clicked": 0.75, "order_placed": 0.25}

PRODUCT_CATALOG = [
    {
        "product_id": f"P{str(i).zfill(4)}",
        "category": random.choice(CATEGORIES),
        "price": round(random.uniform(5, 500), 2),
    }
    for i in range(1, 201)
]

USER_POOL = [f"U{str(i).zfill(5)}" for i in range(1, 5001)]


def build_event() -> dict:
    product = random.choice(PRODUCT_CATALOG)
    event_type = random.choices(
        population=list(EVENT_WEIGHTS.keys()),
        weights=list(EVENT_WEIGHTS.values()),
        k=1,
    )[0]
    quantity = random.randint(1, 3) if event_type == "order_placed" else 0

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "user_id": random.choice(USER_POOL),
        "product_id": product["product_id"],
        "category": product["category"],
        "price": product["price"],
        "quantity": quantity,
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def delivery_report(err, msg):
    if err is not None:
        print(f"[producer] delivery failed: {err}")


def main():
    producer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "ecommerce-event-producer",
    }
    producer = Producer(producer_conf)

    print(f"[producer] starting -> topic='{TOPIC}' rate={EVENTS_PER_SECOND}/s "
          f"bootstrap='{BOOTSTRAP_SERVERS}'")

    sleep_interval = 1.0 / EVENTS_PER_SECOND if EVENTS_PER_SECOND > 0 else 1.0
    sent = 0

    try:
        while True:
            event = build_event()
            producer.produce(
                TOPIC,
                key=event["user_id"],
                value=json.dumps(event),
                callback=delivery_report,
            )
            producer.poll(0)
            sent += 1

            if sent % 50 == 0:
                print(f"[producer] {sent} events sent so far")

            time.sleep(sleep_interval)
    except KeyboardInterrupt:
        print("[producer] stopping...")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
