"""
Kafka Producer - Generates realistic e-commerce clickstream events
Supports real-time streaming and high-throughput benchmark burst mode (10,000+ events/sec).
"""
import sys
import argparse
import json
import random
import time
import uuid
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

fake = Faker()

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
KAFKA_TOPIC = 'clickstream-events'

# Event types and natural flow probabilities
EVENT_TYPES = [
    'page_view', 'add_to_cart', 'remove_from_cart',
    'purchase', 'session_start', 'session_end'
]

# Product catalog for realistic data
PRODUCT_CATALOG = [
    {'id': 'PROD-1001', 'name': 'Wireless Headphones', 'category': 'electronics', 'price': 79.99},
    {'id': 'PROD-1002', 'name': 'Running Shoes', 'category': 'sports', 'price': 129.99},
    {'id': 'PROD-1003', 'name': 'Coffee Maker', 'category': 'home', 'price': 89.99},
    {'id': 'PROD-1004', 'name': 'Yoga Mat', 'category': 'sports', 'price': 29.99},
    {'id': 'PROD-1005', 'name': 'Laptop Stand', 'category': 'electronics', 'price': 49.99},
    {'id': 'PROD-1006', 'name': 'Desk Lamp', 'category': 'home', 'price': 39.99},
    {'id': 'PROD-1007', 'name': 'Water Bottle', 'category': 'sports', 'price': 24.99},
    {'id': 'PROD-1008', 'name': 'Bluetooth Speaker', 'category': 'electronics', 'price': 59.99},
    {'id': 'PROD-1009', 'name': 'Cookbook', 'category': 'books', 'price': 19.99},
    {'id': 'PROD-1010', 'name': 'Smart Watch', 'category': 'electronics', 'price': 299.99},
]

PAGES = ['home', 'product', 'category', 'cart', 'checkout', 'account', 'search']
CATEGORIES = ['electronics', 'clothing', 'books', 'home', 'sports']


class UserSession:
    """Represents a user session with state"""

    def __init__(self):
        self.session_id = str(uuid.uuid4())
        self.user_id = str(uuid.uuid4())
        self.device_type = random.choice(['mobile', 'desktop', 'tablet'])
        self.browser = random.choice(['Chrome', 'Firefox', 'Safari', 'Edge'])
        self.country = fake.country_code()
        self.city = fake.city()
        self.ip_address = fake.ipv4()
        self.user_agent = fake.user_agent()
        self.cart_items = []
        self.viewed_products = []
        self.session_start_time = datetime.utcnow()
        self.is_active = True

    def get_session_context(self):
        """Get common session context for all events"""
        return {
            'session_id': self.session_id,
            'user_id': self.user_id,
            'device_type': self.device_type,
            'browser': self.browser,
            'country': self.country,
            'city': self.city,
            'ip_address': self.ip_address,
            'user_agent': self.user_agent
        }


def generate_event(session, event_type):
    """Generate a structured clickstream event based on event_type and session state"""
    now = datetime.utcnow().isoformat()
    base_event = {
        'event_id': str(uuid.uuid4()),
        'timestamp': now,
        'event_type': event_type,
        'page': random.choice(PAGES),
        'url': f'https://ecommerce.com/{random.choice(PAGES)}',
        'referrer': random.choice(['https://google.com', 'https://facebook.com', 'direct', None]),
        'product_id': None,
        'product_name': None,
        'category': None,
        'price': 0.0,
        'quantity': 0,
        'cart_total_items': len(session.cart_items),
        'order_id': None,
        'total_amount': 0.0,
        'payment_method': None,
        'session_duration_seconds': int((datetime.utcnow() - session.session_start_time).total_seconds())
    }
    base_event.update(session.get_session_context())

    if event_type == 'session_start':
        base_event['page'] = 'home'
        base_event['url'] = 'https://ecommerce.com/'

    elif event_type == 'page_view':
        if base_event['page'] == 'product' or random.random() < 0.5:
            prod = random.choice(PRODUCT_CATALOG)
            session.viewed_products.append(prod)
            base_event.update({
                'product_id': prod['id'],
                'product_name': prod['name'],
                'category': prod['category'],
                'price': prod['price']
            })

    elif event_type == 'add_to_cart':
        prod = random.choice(session.viewed_products) if session.viewed_products else random.choice(PRODUCT_CATALOG)
        qty = random.randint(1, 3)
        session.cart_items.append({'product': prod, 'quantity': qty})
        base_event.update({
            'page': 'product',
            'product_id': prod['id'],
            'product_name': prod['name'],
            'category': prod['category'],
            'price': prod['price'],
            'quantity': qty,
            'cart_total_items': sum(item['quantity'] for item in session.cart_items)
        })

    elif event_type == 'remove_from_cart':
        if session.cart_items:
            removed = session.cart_items.pop(random.randrange(len(session.cart_items)))
            prod = removed['product']
            base_event.update({
                'page': 'cart',
                'product_id': prod['id'],
                'product_name': prod['name'],
                'category': prod['category'],
                'price': prod['price'],
                'quantity': removed['quantity'],
                'cart_total_items': sum(item['quantity'] for item in session.cart_items)
            })

    elif event_type == 'purchase':
        if session.cart_items:
            total_amt = sum(item['product']['price'] * item['quantity'] for item in session.cart_items)
            base_event.update({
                'page': 'checkout',
                'order_id': f"ORD-{random.randint(10000, 99999)}",
                'total_amount': round(total_amt, 2),
                'payment_method': random.choice(['credit_card', 'paypal', 'apple_pay', 'google_pay'])
            })
            session.cart_items = []

    elif event_type == 'session_end':
        session.is_active = False

    return base_event


def create_producer(bootstrap_servers):
    """Create optimized Kafka producer"""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        compression_type='gzip',
        acks=1,
        batch_size=32768,
        linger_ms=10,
        retries=3
    )


def run_burst_benchmark(producer, total_events=50000):
    """Generates high-volume burst traffic to benchmark 10,000+ events/sec ingestion"""
    print(f"🚀 Starting High-Throughput Ingestion Benchmark: {total_events:,} events...")
    start_time = time.time()

    sessions = [UserSession() for _ in range(500)]
    events_sent = 0

    for i in range(total_events):
        session = random.choice(sessions)
        etype = random.choices(EVENT_TYPES, weights=[5, 45, 20, 5, 15, 10])[0]
        event = generate_event(session, etype)

        producer.send(KAFKA_TOPIC, value=event)
        events_sent += 1

        if events_sent % 10000 == 0:
            elapsed = time.time() - start_time
            rate = events_sent / elapsed if elapsed > 0 else 0
            print(f"   Sent {events_sent:,} events | Current Rate: {rate:,.2f} events/sec")

    producer.flush()
    elapsed = time.time() - start_time
    avg_rate = events_sent / elapsed if elapsed > 0 else 0
    print("=" * 60)
    print(f"✅ Benchmark Complete! Sent {events_sent:,} events in {elapsed:.2f}s ({avg_rate:,.2f} events/sec)")
    print("=" * 60)


def run_realtime_simulation(producer, rate_per_sec=10):
    """Simulates realistic continuous user sessions"""
    print(f"⚡ Starting Real-Time Session Simulation (~{rate_per_sec} events/sec)...")
    sessions_completed = 0
    events_sent = 0

    try:
        while True:
            session = UserSession()
            # Session start
            producer.send(KAFKA_TOPIC, value=generate_event(session, 'session_start'))
            events_sent += 1

            # Page views
            for _ in range(random.randint(2, 5)):
                producer.send(KAFKA_TOPIC, value=generate_event(session, 'page_view'))
                events_sent += 1

            # Add to cart
            if random.random() < 0.7:
                producer.send(KAFKA_TOPIC, value=generate_event(session, 'add_to_cart'))
                events_sent += 1

                # Purchase (40% conversion of cart users)
                if random.random() < 0.4:
                    producer.send(KAFKA_TOPIC, value=generate_event(session, 'purchase'))
                    events_sent += 1

            # Session end
            producer.send(KAFKA_TOPIC, value=generate_event(session, 'session_end'))
            events_sent += 1
            sessions_completed += 1

            if sessions_completed % 5 == 0:
                print(f"📊 Live Stats: {sessions_completed} sessions | ~{events_sent} events published")

            time.sleep(1.0 / max(rate_per_sec, 1))

    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush()
        producer.close()


def generate_direct_parquet(output_path="./data_lake/raw_events", total_events=20000):
    """Fallback function: Writes generated clickstream events directly into partitioned Parquet files"""
    import os
    import pandas as pd
    print(f"⚠️ Kafka connection unavailable. Writing {total_events:,} events directly to Data Lake Parquet: '{output_path}'...")
    sessions = [UserSession() for _ in range(500)]
    events = []
    for _ in range(total_events):
        session = random.choice(sessions)
        etype = random.choices(EVENT_TYPES, weights=[5, 45, 20, 5, 15, 10])[0]
        events.append(generate_event(session, etype))

    df = pd.DataFrame(events)
    df['event_timestamp'] = pd.to_datetime(df['timestamp'])
    df['year'] = df['event_timestamp'].dt.year
    df['month'] = df['event_timestamp'].dt.month
    df['day'] = df['event_timestamp'].dt.day
    df['hour'] = df['event_timestamp'].dt.hour
    df.drop(columns=['event_timestamp'], inplace=True)

    os.makedirs(output_path, exist_ok=True)
    out_file = os.path.join(output_path, f"events_{uuid.uuid4().hex[:8]}.parquet")
    df.to_parquet(out_file, index=False)
    print(f"✅ Fallback generation complete: Saved {len(df):,} events to '{out_file}'")


def main():
    parser = argparse.ArgumentParser(description="Clickstream Kafka Producer")
    parser.add_argument('--burst', action='store_true', help="Run high-throughput 10,000+ events/sec benchmark")
    parser.add_argument('--count', type=int, default=20000, help="Number of events in burst mode")
    parser.add_argument('--rate', type=int, default=10, help="Events per second in realtime mode")
    parser.add_argument('--bootstrap-server', type=str, default='localhost:9092', help="Kafka bootstrap server")
    args = parser.parse_args()

    try:
        producer = create_producer([args.bootstrap_server])
        if args.burst:
            run_burst_benchmark(producer, total_events=args.count)
        else:
            run_realtime_simulation(producer, rate_per_sec=args.rate)
    except Exception as e:
        print(f"⚠️ Unable to connect to Kafka broker at {args.bootstrap_server}: {e}")
        generate_direct_parquet(output_path="./data_lake/raw_events", total_events=args.count)


if __name__ == "__main__":
    main()
