"""
generate_sample_data.py
Generate synthetic e-commerce datasets using Faker with a fixed random seed.
Outputs CSV files to data/source/sample/.
"""

import os
import random
import csv
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

# ── Config ────────────────────────────────────────────────────────────────────
SEED = 42
OUTPUT_DIR = Path("data/source/sample")

NUM_CUSTOMERS = 1000
NUM_PRODUCTS = 200
NUM_ORDERS = 5000
NUM_TRANSACTIONS = 8000
NUM_ORDER_ITEMS = 12000
NUM_PAYMENTS = 5500
NUM_SHIPMENTS = 4800
NUM_WEB_EVENTS = 20000
NUM_INVENTORY_SNAPSHOTS = 2000

DATE_START = datetime(2025, 1, 1)
DATE_END = datetime(2026, 7, 31)

fake = Faker()
Faker.seed(SEED)
random.seed(SEED)

# ── Helpers ───────────────────────────────────────────────────────────────────

def random_date(start: datetime = DATE_START, end: datetime = DATE_END) -> datetime:
    delta = end - start
    return start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))


def fmt_dt(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def fmt_date(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d")


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"  {path.name:<35} {len(rows):>6,} rows → {path}")


# ── Entity generators ─────────────────────────────────────────────────────────

def generate_customers(n: int) -> list[dict]:
    tiers = ["Bronze", "Silver", "Gold", "Platinum"]
    rows = []
    for i in range(1, n + 1):
        signup = random_date(DATE_START, DATE_END - timedelta(days=30))
        rows.append({
            "customer_id": f"CUST{i:06d}",
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "email": fake.unique.email(),
            "phone": fake.phone_number(),
            "city": fake.city(),
            "state": fake.state(),
            "country": fake.country_code(representation="alpha-2"),
            "postal_code": fake.postcode(),
            "signup_date": fmt_date(signup),
            "tier": random.choice(tiers),
            "is_active": random.choice([True, True, True, False]),
            "created_at": fmt_dt(signup),
            "updated_at": fmt_dt(signup + timedelta(days=random.randint(0, 180))),
        })
    return rows


def generate_products(n: int) -> list[dict]:
    categories = ["Electronics", "Clothing", "Books", "Home & Kitchen", "Sports",
                  "Beauty", "Toys", "Grocery", "Automotive", "Office"]
    brands = ["TechPro", "StyleCo", "ReadMore", "HomeEase", "SportFit",
              "GlowUp", "FunZone", "FreshBite", "AutoParts", "OfficePro"]
    rows = []
    for i in range(1, n + 1):
        cat_idx = random.randint(0, len(categories) - 1)
        cost = round(random.uniform(2.0, 500.0), 2)
        price = round(cost * random.uniform(1.2, 3.5), 2)
        rows.append({
            "product_id": f"PROD{i:05d}",
            "product_name": fake.catch_phrase(),
            "category": categories[cat_idx],
            "subcategory": fake.word().capitalize(),
            "brand": brands[cat_idx],
            "sku": fake.bothify(text="??-#####").upper(),
            "unit_price": price,
            "cost_price": cost,
            "weight_kg": round(random.uniform(0.1, 20.0), 2),
            "in_stock": random.choice([True, True, True, False]),
            "rating": round(random.uniform(1.0, 5.0), 1),
            "review_count": random.randint(0, 5000),
            "created_at": fmt_dt(random_date(DATE_START, DATE_START + timedelta(days=60))),
        })
    return rows


def generate_orders(n: int, customer_ids: list[str]) -> list[dict]:
    statuses = ["pending", "confirmed", "processing", "shipped", "delivered", "cancelled", "returned"]
    weights = [0.05, 0.10, 0.10, 0.15, 0.50, 0.07, 0.03]
    channels = ["web", "mobile_app", "phone", "in_store"]
    rows = []
    for i in range(1, n + 1):
        order_date = random_date()
        rows.append({
            "order_id": f"ORD{i:07d}",
            "customer_id": random.choice(customer_ids),
            "order_date": fmt_dt(order_date),
            "order_status": random.choices(statuses, weights=weights)[0],
            "channel": random.choice(channels),
            "total_amount": round(random.uniform(5.0, 2000.0), 2),
            "discount_amount": round(random.uniform(0.0, 100.0), 2),
            "shipping_amount": round(random.uniform(0.0, 25.0), 2),
            "tax_amount": round(random.uniform(0.5, 200.0), 2),
            "currency": "USD",
            "promo_code": random.choice([None, None, None, fake.bothify(text="PROMO-???##").upper()]),
            "created_at": fmt_dt(order_date),
            "updated_at": fmt_dt(order_date + timedelta(hours=random.randint(0, 48))),
        })
    return rows


def generate_order_items(n: int, order_ids: list[str], product_ids: list[str]) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        qty = random.randint(1, 10)
        unit_price = round(random.uniform(5.0, 500.0), 2)
        rows.append({
            "order_item_id": f"OI{i:08d}",
            "order_id": random.choice(order_ids),
            "product_id": random.choice(product_ids),
            "quantity": qty,
            "unit_price": unit_price,
            "discount_pct": round(random.uniform(0.0, 30.0), 2),
            "line_total": round(qty * unit_price, 2),
            "created_at": fmt_dt(random_date()),
        })
    return rows


def generate_transactions(n: int, customer_ids: list[str], product_ids: list[str]) -> list[dict]:
    statuses = ["completed", "completed", "completed", "failed", "refunded", "pending"]
    payment_methods = ["credit_card", "debit_card", "paypal", "bank_transfer", "crypto", "gift_card"]
    rows = []
    for i in range(1, n + 1):
        ts = random_date()
        rows.append({
            "transaction_id": f"TXN{i:09d}",
            "customer_id": random.choice(customer_ids),
            "product_id": random.choice(product_ids),
            "amount": round(random.uniform(1.0, 3000.0), 2),
            "quantity": random.randint(1, 20),
            "status": random.choice(statuses),
            "payment_method": random.choice(payment_methods),
            "currency": "USD",
            "transaction_timestamp": fmt_dt(ts),
            "created_at": fmt_dt(ts),
        })
    return rows


def generate_payments(n: int, order_ids: list[str]) -> list[dict]:
    methods = ["credit_card", "debit_card", "paypal", "bank_transfer", "crypto", "gift_card"]
    statuses = ["success", "success", "success", "failed", "pending", "refunded"]
    rows = []
    for i in range(1, n + 1):
        ts = random_date()
        rows.append({
            "payment_id": f"PAY{i:08d}",
            "order_id": random.choice(order_ids),
            "payment_method": random.choice(methods),
            "amount": round(random.uniform(5.0, 2000.0), 2),
            "currency": "USD",
            "status": random.choice(statuses),
            "gateway": random.choice(["stripe", "braintree", "adyen", "square"]),
            "gateway_transaction_id": fake.uuid4(),
            "payment_timestamp": fmt_dt(ts),
            "created_at": fmt_dt(ts),
        })
    return rows


def generate_shipments(n: int, order_ids: list[str]) -> list[dict]:
    carriers = ["FedEx", "UPS", "USPS", "DHL", "OnTrac"]
    statuses = ["label_created", "picked_up", "in_transit", "out_for_delivery", "delivered", "failed_delivery"]
    rows = []
    for i in range(1, n + 1):
        ship_date = random_date()
        est_days = random.randint(2, 10)
        rows.append({
            "shipment_id": f"SHIP{i:08d}",
            "order_id": random.choice(order_ids),
            "carrier": random.choice(carriers),
            "tracking_number": fake.bothify(text="??################").upper(),
            "status": random.choice(statuses),
            "ship_date": fmt_date(ship_date),
            "estimated_delivery_date": fmt_date(ship_date + timedelta(days=est_days)),
            "actual_delivery_date": fmt_date(ship_date + timedelta(days=est_days + random.randint(-1, 5)))
                                    if random.random() > 0.3 else None,
            "weight_kg": round(random.uniform(0.1, 30.0), 2),
            "shipping_cost": round(random.uniform(3.0, 50.0), 2),
            "created_at": fmt_dt(ship_date),
        })
    return rows


def generate_web_events(n: int, customer_ids: list[str], product_ids: list[str]) -> list[dict]:
    event_types = ["page_view", "product_view", "add_to_cart", "remove_from_cart",
                   "checkout_start", "purchase", "search", "wishlist_add"]
    weights = [0.30, 0.25, 0.15, 0.05, 0.08, 0.07, 0.07, 0.03]
    devices = ["desktop", "mobile", "tablet"]
    browsers = ["Chrome", "Firefox", "Safari", "Edge"]
    rows = []
    for i in range(1, n + 1):
        rows.append({
            "event_id": f"EVT{i:010d}",
            "customer_id": random.choice(customer_ids + [None] * 200),
            "session_id": fake.uuid4(),
            "event_type": random.choices(event_types, weights=weights)[0],
            "product_id": random.choice(product_ids + [None] * 300),
            "page_url": f"/{random.choice(['products', 'category', 'cart', 'checkout'])}/{fake.slug()}",
            "referrer": random.choice(["google", "facebook", "email", "direct", None]),
            "device_type": random.choice(devices),
            "browser": random.choice(browsers),
            "event_timestamp": fmt_dt(random_date()),
            "session_duration_sec": random.randint(5, 1800) if random.random() > 0.2 else None,
        })
    return rows


def generate_inventory_snapshots(n: int, product_ids: list[str]) -> list[dict]:
    warehouses = ["WH-EAST", "WH-WEST", "WH-CENTRAL", "WH-SOUTH"]
    rows = []
    for i in range(1, n + 1):
        snap_date = random_date()
        current_stock = random.randint(0, 2000)
        rows.append({
            "snapshot_id": f"INV{i:08d}",
            "product_id": random.choice(product_ids),
            "warehouse_id": random.choice(warehouses),
            "snapshot_date": fmt_date(snap_date),
            "current_stock": current_stock,
            "reserved_stock": random.randint(0, min(current_stock, 200)),
            "reorder_point": random.randint(10, 100),
            "reorder_quantity": random.randint(50, 500),
            "unit_cost": round(random.uniform(1.0, 300.0), 2),
            "created_at": fmt_dt(snap_date),
        })
    return rows


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Generating synthetic e-commerce data (seed={SEED}) → {OUTPUT_DIR}\n")

    customers = generate_customers(NUM_CUSTOMERS)
    write_csv(OUTPUT_DIR / "customers.csv", customers)

    products = generate_products(NUM_PRODUCTS)
    write_csv(OUTPUT_DIR / "products.csv", products)

    customer_ids = [c["customer_id"] for c in customers]
    product_ids = [p["product_id"] for p in products]

    orders = generate_orders(NUM_ORDERS, customer_ids)
    write_csv(OUTPUT_DIR / "orders.csv", orders)

    order_ids = [o["order_id"] for o in orders]

    write_csv(OUTPUT_DIR / "order_items.csv",
              generate_order_items(NUM_ORDER_ITEMS, order_ids, product_ids))

    write_csv(OUTPUT_DIR / "transactions.csv",
              generate_transactions(NUM_TRANSACTIONS, customer_ids, product_ids))

    write_csv(OUTPUT_DIR / "payments.csv",
              generate_payments(NUM_PAYMENTS, order_ids))

    write_csv(OUTPUT_DIR / "shipments.csv",
              generate_shipments(NUM_SHIPMENTS, order_ids))

    write_csv(OUTPUT_DIR / "web_events.csv",
              generate_web_events(NUM_WEB_EVENTS, customer_ids, product_ids))

    write_csv(OUTPUT_DIR / "inventory_snapshots.csv",
              generate_inventory_snapshots(NUM_INVENTORY_SNAPSHOTS, product_ids))

    print("\nData generation complete.")


if __name__ == "__main__":
    main()
