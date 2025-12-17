"""
Kafka Producer - Generates realistic e-commerce clickstream events
"""
import json
import time
import random
from datetime import datetime, timedelta
from kafka import KafkaProducer
from faker import Faker
import uuid

fake = Faker()

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
KAFKA_TOPIC = 'clickstream-events'

# Event types and their natural flow probabilities
EVENT_TYPES = [
    'page_view', 'add_to_cart', 'remove_from_cart',
    'purchase', 'session_start', 'session_end'
]

# Product catalog for realistic data
PRODUCT_CATALOG = [
    {'id': 'PROD-1001', 'name': 'Wireless Headphones',
        'category': 'electronics', 'price': 79.99},
    {'id': 'PROD-1002', 'name': 'Running Shoes',
        'category': 'sports', 'price': 129.99},
    {'id': 'PROD-1003', 'name': 'Coffee Maker',
        'category': 'home', 'price': 89.99},
    {'id': 'PROD-1004', 'name': 'Yoga Mat', 'category': 'sports', 'price': 29.99},
    {'id': 'PROD-1005', 'name': 'Laptop Stand',
        'category': 'electronics', 'price': 49.99},
    {'id': 'PROD-1006', 'name': 'Desk Lamp', 'category': 'home', 'price': 39.99},
    {'id': 'PROD-1007', 'name': 'Water Bottle',
        'category': 'sports', 'price': 24.99},
    {'id': 'PROD-1008', 'name': 'Bluetooth Speaker',
        'category': 'electronics', 'price': 59.99},
    {'id': 'PROD-1009', 'name': 'Cookbook', 'category': 'books', 'price': 19.99},
    {'id': 'PROD-1010', 'name': 'Smart Watch',
        'category': 'electronics', 'price': 299.99},
]

PAGES = ['home', 'product', 'category',
         'cart', 'checkout', 'account', 'search']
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
        self.cart_items = []  # Track items in cart
        self.viewed_products = []  # Track viewed products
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


def generate_session_start_event(session):
    """Generate session_start event"""
    event = {
        'event_id': str(uuid.uuid4()),
        'timestamp': session.session_start_time.isoformat(),
        'event_type': 'session_start',
        'page': 'home',
        'url': 'https://ecommerce.com/',
        'referrer': random.choice([
            'https://google.com',
            'https://facebook.com',
            'direct',
            'https://instagram.com',
            None
        ]),
    }
    event.update(session.get_session_context())
    return event


def generate_page_view_event(session):
    """Generate page_view event"""
    page = random.choice(PAGES)

    event = {
        'event_id': str(uuid.uuid4()),
        'timestamp': datetime.utcnow().isoformat(),
        'event_type': 'page_view',
        'page': page,
        'url': f'https://ecommerce.com/{page}',
        'referrer': f'https://ecommerce.com/{random.choice(PAGES)}',
    }

    # If viewing a product page, include product details
    if page == 'product' or random.random() < 0.4:
        product = random.choice(PRODUCT_CATALOG)
        session.viewed_products.append(product)
        event.update({
            'product_id': product['id'],
            'product_name': product['name'],
            'category': product['category'],
            'price': product['price']
        })

    event.update(session.get_session_context())
    return event


def generate_add_to_cart_event(session):
    """Generate add_to_cart event"""
    # Select from viewed products or random
    if session.viewed_products and random.random() < 0.7:
        product = random.choice(session.viewed_products)
    else:
        product = random.choice(PRODUCT_CATALOG)

    quantity = random.randint(1, 3)

    # Add to session cart
    session.cart_items.append({
        'product': product,
        'quantity': quantity
    })

    event = {
        'event_id': str(uuid.uuid4()),
        'timestamp': datetime.utcnow().isoformat(),
        'event_type': 'add_to_cart',
        'page': 'product',
        'url': f'https://ecommerce.com/product/{product["id"]}',
        'product_id': product['id'],
        'product_name': product['name'],
        'category': product['category'],
        'price': product['price'],
        'quantity': quantity,
        'cart_total_items': len(session.cart_items)
    }

    event.update(session.get_session_context())
    return event


def generate_remove_from_cart_event(session):
    """Generate remove_from_cart event"""
    if not session.cart_items:
        return None

    # Remove a random item from cart
    cart_item = random.choice(session.cart_items)
    session.cart_items.remove(cart_item)

    product = cart_item['product']

    event = {
        'event_id': str(uuid.uuid4()),
        'timestamp': datetime.utcnow().isoformat(),
        'event_type': 'remove_from_cart',
        'page': 'cart',
        'url': 'https://ecommerce.com/cart',
        'product_id': product['id'],
        'product_name': product['name'],
        'category': product['category'],
        'price': product['price'],
        'quantity': cart_item['quantity'],
        'cart_total_items': len(session.cart_items)
    }

    event.update(session.get_session_context())
    return event


def generate_purchase_event(session):
    """Generate purchase event"""
    if not session.cart_items:
        return None

    order_id = f"ORD-{random.randint(10000, 99999)}"

    # Calculate order total
    total_amount = sum(
        item['product']['price'] * item['quantity']
        for item in session.cart_items
    )

    total_items = sum(item['quantity'] for item in session.cart_items)

    event = {
        'event_id': str(uuid.uuid4()),
        'timestamp': datetime.utcnow().isoformat(),
        'event_type': 'purchase',
        'page': 'checkout',
        'url': 'https://ecommerce.com/checkout/success',
        'order_id': order_id,
        'total_amount': round(total_amount, 2),
        'total_items': total_items,
        'payment_method': random.choice(['credit_card', 'paypal', 'apple_pay', 'google_pay']),
        'items': [
            {
                'product_id': item['product']['id'],
                'product_name': item['product']['name'],
                'category': item['product']['category'],
                'price': item['product']['price'],
                'quantity': item['quantity']
            }
            for item in session.cart_items
        ]
    }

    event.update(session.get_session_context())

    # Clear cart after purchase
    session.cart_items = []

    return event


def generate_session_end_event(session):
    """Generate session_end event"""
    session_duration = (datetime.utcnow() -
                        session.session_start_time).total_seconds()

    event = {
        'event_id': str(uuid.uuid4()),
        'timestamp': datetime.utcnow().isoformat(),
        'event_type': 'session_end',
        'page': random.choice(['home', 'product', 'cart', 'checkout']),
        'url': 'https://ecommerce.com/exit',
        'session_duration_seconds': int(session_duration),
        'total_page_views': len(session.viewed_products),
        'total_cart_adds': len(session.cart_items),
    }

    event.update(session.get_session_context())
    session.is_active = False

    return event


def simulate_user_session(producer):
    """Simulate a complete user session with realistic event flow"""
    session = UserSession()

    # 1. Session Start
    event = generate_session_start_event(session)
    producer.send(KAFKA_TOPIC, value=event)
    print(f"Session Started: {session.session_id[:8]}...")
    time.sleep(random.uniform(0.1, 0.3))

    # 2. Browse products (3-8 page views)
    num_page_views = random.randint(3, 8)
    for i in range(num_page_views):
        event = generate_page_view_event(session)
        producer.send(KAFKA_TOPIC, value=event)
        print(f"   Page View {i+1}: {event['page']}")
        time.sleep(random.uniform(0.5, 2))

    # 3. Add to cart (70% chance)
    if random.random() < 0.7:
        num_cart_adds = random.randint(1, 3)
        for _ in range(num_cart_adds):
            event = generate_add_to_cart_event(session)
            producer.send(KAFKA_TOPIC, value=event)
            print(f"   Added to Cart: {event['product_name']}")
            time.sleep(random.uniform(0.5, 1.5))

        # 4. Remove from cart (20% chance)
        if session.cart_items and random.random() < 0.2:
            event = generate_remove_from_cart_event(session)
            if event:
                producer.send(KAFKA_TOPIC, value=event)
                print(f"   Removed from Cart: {event['product_name']}")
                time.sleep(random.uniform(0.3, 1))

        # 5. Purchase (40% of sessions with cart items)
        if session.cart_items and random.random() < 0.4:
            event = generate_purchase_event(session)
            if event:
                producer.send(KAFKA_TOPIC, value=event)
                print(
                    f"   Purchase: Order {event['order_id']} - ${event['total_amount']}")
                time.sleep(random.uniform(1, 2))

    # 6. Session End
    event = generate_session_end_event(session)
    producer.send(KAFKA_TOPIC, value=event)
    print(
        f"Session Ended: {session.session_id[:8]}... (Duration: {event['session_duration_seconds']}s)\n")


def create_producer():
    """Create Kafka producer with configuration"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        compression_type='gzip',
        acks='all',
        retries=3,
        max_in_flight_requests_per_connection=5
    )


def main():
    """Main producer loop - simulates concurrent user sessions"""
    producer = create_producer()
    print(f"Starting Clickstream Producer")
    print(f"Kafka Topic: {KAFKA_TOPIC}")
    print(f"Simulating realistic user sessions...\n")
    print("=" * 60)

    events_sent = 0
    sessions_completed = 0

    try:
        while True:
            # Simulate multiple concurrent sessions
            num_concurrent_sessions = random.randint(2, 5)

            for _ in range(num_concurrent_sessions):
                simulate_user_session(producer)
                sessions_completed += 1

                # Count approximate events per session
                events_sent += random.randint(8, 15)

                if sessions_completed % 10 == 0:
                    print(
                        f"📊 Stats: {sessions_completed} sessions | ~{events_sent} events")
                    print("=" * 60)

            # Delay between session batches
            time.sleep(random.uniform(1, 3))

    except KeyboardInterrupt:
        print(f"\n\nShutting down gracefully...")
        print(f"Completed {sessions_completed} sessions")
        print(f"Sent ~{events_sent} events")
    finally:
        producer.flush()
        producer.close()
        print("Producer stopped")


if __name__ == "__main__":
    main()
