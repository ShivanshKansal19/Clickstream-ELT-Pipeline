import json
import time
import random
from datetime import datetime, timezone
from faker import Faker
from kafka import KafkaProducer

fake = Faker()

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "clickstream_raw"

p = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)

event_types = ["page_view", "add_to_cart", "remove_from_cart",
               "purchase", "session_start", "session_end"]
pages = ["home", "category", "product", "search", "checkout"]


def gen_event():
    evt = {
        "event_id": fake.uuid4(),
        "user_id": str(random.randint(1, 200_000)),
        "session_id": fake.uuid4(),
        "event_type": random.choices(event_types, weights=[70, 10, 5, 3, 6, 6])[0],
        "timestamp": datetime.utcnow().replace(tzinfo=timezone.utc).isoformat(),
        "page": random.choice(pages),
        "product_id": str(random.randint(1, 5000)) if random.random() < 0.5 else None,
        "price": round(random.uniform(5.0, 500.0), 2) if random.random() < 0.2 else None,
        "user_agent": fake.user_agent(),
        "referrer": fake.url(),
    }
    return evt


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")


if __name__ == "__main__":
    target_rate = 5000  # desired events per second (tune machine accordingly)
    batch_size = 200
    print("Starting producer to", TOPIC)
    try:
        while True:
            t0 = time.time()
            for _ in range(batch_size):
                ev = gen_event()
                p.send(TOPIC, json.dumps(ev).encode(
                    "utf-8")).add_callback(delivery_report)
            p.flush()
            elapsed = time.time() - t0
            # sleep to approximate target_rate
            sleep_time = max(0, (batch_size / target_rate) - elapsed)
            if sleep_time > 0:
                time.sleep(sleep_time)
    except KeyboardInterrupt:
        print("Stopping producer.")
