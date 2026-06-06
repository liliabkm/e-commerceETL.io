import argparse
import json
import logging
import random
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Optional

from faker import Faker
from kafka import KafkaProducer
from kafka.errors import KafkaError

# ─── Configuration du Logging ─────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("orders_producer")

# ─── Configuration Kafka & Distributions ──────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "ecommerce.orders"

ORDER_STATUSES = ["created", "processing", "succeeded", "failed", "refunded"]
STATUS_WEIGHTS = [0.05, 0.10, 0.75, 0.07, 0.03]

PAYMENT_METHODS = ["card", "apple_pay", "google_pay", "bank_transfer", "klarna"]
PAYMENT_METHOD_WEIGHTS = [0.55, 0.15, 0.10, 0.12, 0.08]

CHANNELS = ["organic_search", "paid_search", "social", "email", "direct", "referral"]
CHANNEL_WEIGHTS = [0.30, 0.20, 0.18, 0.15, 0.12, 0.05]

PRODUCTS = [
    {"id": "prod_001", "name": "Wireless Headphones Pro", "category": "electronics", "base_price": 149.99},
    {"id": "prod_002", "name": "Running Shoes X3",        "category": "sports",      "base_price": 89.99},
    {"id": "prod_003", "name": "Organic Coffee Blend",    "category": "food",        "base_price": 24.99},
    {"id": "prod_004", "name": "Yoga Mat Premium",        "category": "sports",      "base_price": 45.00},
    {"id": "prod_005", "name": "Smart Watch Series 5",    "category": "electronics", "base_price": 299.99},
    {"id": "prod_006", "name": "Leather Wallet",          "category": "fashion",     "base_price": 39.99},
    {"id": "prod_007", "name": "Protein Powder 2kg",      "category": "food",        "base_price": 54.99},
    {"id": "prod_008", "name": "Desk Lamp LED",           "category": "home",        "base_price": 34.99},
]

COUNTRIES = ["US", "CA", "GB", "DE", "FR", "AU", "NL", "ES", "IT", "JP"]
COUNTRY_WEIGHTS = [0.40, 0.12, 0.10, 0.08, 0.07, 0.06, 0.05, 0.04, 0.04, 0.04]


# ─── Modèles de Données ───────────────────────────────────────────────────────

@dataclass
class OrderItem:
    product_id: str
    product_name: str
    category: str
    quantity: int
    unit_price: float
    total_price: float


@dataclass
class OrderEvent:
    event_id: str          # ID unique de l'événement (clé d'idempotence)
    order_id: str          # ID de la commande, stable à travers les statuts
    customer_id: str
    event_type: str        
    event_timestamp: str   
    status: str
    items: list
    subtotal: float
    discount_amount: float
    shipping_amount: float
    tax_amount: float
    total_amount: float
    currency: str
    channel: str           
    payment_method: str
    country: str
    city: str
    schema_version: str = "1.0"
    producer_id: str = "orders_producer_v1"


# ─── Générateur d'Événements ──────────────────────────────────────────────────

fake = Faker()
Faker.seed(0) # Reproductibilité du jeu de test


def generate_order_event(customer_id: Optional[str] = None) -> OrderEvent:
    """ Simule un payload d'achat e-commerce réaliste """
    order_id = f"ord_{uuid.uuid4().hex[:16]}"
    customer_id = customer_id or f"cust_{uuid.uuid4().hex[:12]}"
    country = random.choices(COUNTRIES, weights=COUNTRY_WEIGHTS)[0]
    status = random.choices(ORDER_STATUSES, weights=STATUS_WEIGHTS)[0]

    # Génère entre 1 et 4 articles par commande
    num_items = random.choices([1, 2, 3, 4], weights=[0.50, 0.30, 0.15, 0.05])[0]
    selected_products = random.sample(PRODUCTS, min(num_items, len(PRODUCTS)))

    items = []
    subtotal = 0.0
    for product in selected_products:
        quantity = random.randint(1, 3)
        # Fluctuation de prix artificielle de ±5% pour le réalisme
        unit_price = round(product["base_price"] * random.uniform(0.95, 1.05), 2)
        total = round(unit_price * quantity, 2)
        subtotal += total
        items.append(asdict(OrderItem(
            product_id=product["id"],
            product_name=product["name"],
            category=product["category"],
            quantity=quantity,
            unit_price=unit_price,
            total_price=total,
        )))

    subtotal = round(subtotal, 2)
    discount = round(subtotal * random.choice([0, 0, 0, 0.05, 0.10, 0.15]), 2)
    shipping = 0.0 if subtotal > 100 else round(random.uniform(4.99, 12.99), 2)
    tax = round((subtotal - discount) * 0.08, 2)
    total = round(subtotal - discount + shipping + tax, 2)

    return OrderEvent(
        event_id=f"evt_{uuid.uuid4().hex}",
        order_id=order_id,
        customer_id=customer_id,
        event_type=f"order.{status}",
        event_timestamp=datetime.now(timezone.utc).isoformat(),
        status=status,
        items=items,
        subtotal=subtotal,
        discount_amount=discount,
        shipping_amount=shipping,
        tax_amount=tax,
        total_amount=total,
        currency="USD",
        channel=random.choices(CHANNELS, weights=CHANNEL_WEIGHTS)[0],
        payment_method=random.choices(PAYMENT_METHODS, weights=PAYMENT_METHOD_WEIGHTS)[0],
        country=country,
        city=fake.city(),
    )


# ─── Configuration & Boucle Kafka ─────────────────────────────────────────────

def create_producer() -> KafkaProducer:
    """ Initialise le producer avec garanties d'ordre et de livraison """
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
        compression_type="gzip",
        linger_ms=10,
        batch_size=16384,
    )


def on_send_success(record_metadata):
    log.debug(
        f"✓ Delivered → topic={record_metadata.topic} "
        f"partition={record_metadata.partition} "
        f"offset={record_metadata.offset}"
    )


def on_send_error(exc):
    log.error(f"✗ Delivery failed: {exc}")


def run_producer(interval_seconds: float = 1.0, count: Optional[int] = None):
    log.info(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
    log.info(f"Publishing to topic: {TOPIC}")

    producer = create_producer()
    sent = 0

    try:
        while count is None or sent < count:
            event = generate_order_event()
            event_dict = asdict(event)

            # Partitionnement par order_id pour garantir l'ordre chronologique des statuts
            future = producer.send(
                topic=TOPIC,
                key=event.order_id,
                value=event_dict,
            )
            future.add_callback(on_send_success)
            future.add_errback(on_send_error)

            sent += 1
            log.info(
                f"[{sent}] order_id={event.order_id} | "
                f"status={event.status} | "
                f"total=${event.total_amount:.2f} | "
                f"country={event.country}"
            )

            if interval_seconds > 0:
                time.sleep(interval_seconds)

    except KeyboardInterrupt:
        log.info("Interrupted — shutting down producer")
    finally:
        # Vidage du buffer avant fermeture
        log.info("Flushing buffered records...")
        producer.flush(timeout=10)
        producer.close()
        log.info(f"Done. Sent {sent} events to topic '{TOPIC}'")


# ─── CLI Entrypoint ───────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E-Commerce Order Events Producer")
    parser.add_argument(
        "--interval", type=float, default=1.0,
        help="Seconds between events (default: 1.0)"
    )
    parser.add_argument(
        "--burst", action="store_true",
        help="Send events as fast as possible (no delay)"
    )
    parser.add_argument(
        "--count", type=int, default=None,
        help="Stop after N events (default: run forever)"
    )
    args = parser.parse_args()

    interval = 0.0 if args.burst else args.interval
    run_producer(interval_seconds=interval, count=args.count)