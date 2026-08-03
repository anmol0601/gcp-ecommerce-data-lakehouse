"""
test_data_generation.py
Tests for synthetic data generation.
"""

import sys
import csv
import pytest
from pathlib import Path

# Allow imports from project root when running pytest from project root
sys.path.insert(0, str(Path(__file__).parent.parent))

from scripts.generate_sample_data import (
    generate_customers,
    generate_products,
    generate_orders,
    generate_order_items,
    generate_transactions,
    generate_payments,
    generate_shipments,
    generate_web_events,
    generate_inventory_snapshots,
)

CUSTOMER_IDS = [f"CUST{i:06d}" for i in range(1, 101)]
PRODUCT_IDS = [f"PROD{i:05d}" for i in range(1, 21)]
ORDER_IDS = [f"ORD{i:07d}" for i in range(1, 101)]


class TestCustomerGeneration:
    def test_returns_correct_count(self):
        rows = generate_customers(50)
        assert len(rows) == 50

    def test_customer_ids_unique(self):
        rows = generate_customers(100)
        ids = [r["customer_id"] for r in rows]
        assert len(ids) == len(set(ids))

    def test_required_fields_present(self):
        rows = generate_customers(10)
        required = ["customer_id", "first_name", "last_name", "email", "signup_date"]
        for row in rows:
            for field in required:
                assert field in row, f"Missing field: {field}"

    def test_tier_valid(self):
        valid_tiers = {"Bronze", "Silver", "Gold", "Platinum"}
        rows = generate_customers(100)
        for row in rows:
            assert row["tier"] in valid_tiers


class TestProductGeneration:
    def test_returns_correct_count(self):
        rows = generate_products(20)
        assert len(rows) == 20

    def test_unit_price_positive(self):
        rows = generate_products(50)
        for row in rows:
            assert float(row["unit_price"]) > 0

    def test_cost_price_less_than_unit_price(self):
        rows = generate_products(50)
        for row in rows:
            assert float(row["cost_price"]) < float(row["unit_price"]), (
                f"Cost {row['cost_price']} >= price {row['unit_price']}"
            )

    def test_rating_in_range(self):
        rows = generate_products(100)
        for row in rows:
            assert 1.0 <= float(row["rating"]) <= 5.0


class TestTransactionGeneration:
    def test_returns_correct_count(self):
        rows = generate_transactions(200, CUSTOMER_IDS, PRODUCT_IDS)
        assert len(rows) == 200

    def test_transaction_ids_unique(self):
        rows = generate_transactions(500, CUSTOMER_IDS, PRODUCT_IDS)
        ids = [r["transaction_id"] for r in rows]
        assert len(ids) == len(set(ids))

    def test_amount_non_negative(self):
        rows = generate_transactions(200, CUSTOMER_IDS, PRODUCT_IDS)
        for row in rows:
            assert float(row["amount"]) >= 0, f"Negative amount: {row['amount']}"

    def test_quantity_positive(self):
        rows = generate_transactions(200, CUSTOMER_IDS, PRODUCT_IDS)
        for row in rows:
            assert int(row["quantity"]) > 0, f"Non-positive quantity: {row['quantity']}"

    def test_customer_ids_from_pool(self):
        rows = generate_transactions(100, CUSTOMER_IDS, PRODUCT_IDS)
        customer_id_set = set(CUSTOMER_IDS)
        for row in rows:
            assert row["customer_id"] in customer_id_set

    def test_status_valid(self):
        valid_statuses = {"completed", "failed", "refunded", "pending"}
        rows = generate_transactions(200, CUSTOMER_IDS, PRODUCT_IDS)
        for row in rows:
            assert row["status"] in valid_statuses


class TestOrderGeneration:
    def test_returns_correct_count(self):
        rows = generate_orders(50, CUSTOMER_IDS)
        assert len(rows) == 50

    def test_order_ids_unique(self):
        rows = generate_orders(200, CUSTOMER_IDS)
        ids = [r["order_id"] for r in rows]
        assert len(ids) == len(set(ids))

    def test_total_amount_non_negative(self):
        rows = generate_orders(100, CUSTOMER_IDS)
        for row in rows:
            assert float(row["total_amount"]) >= 0


class TestWebEventGeneration:
    def test_returns_correct_count(self):
        rows = generate_web_events(100, CUSTOMER_IDS, PRODUCT_IDS)
        assert len(rows) == 100

    def test_event_types_valid(self):
        valid_types = {
            "page_view", "product_view", "add_to_cart", "remove_from_cart",
            "checkout_start", "purchase", "search", "wishlist_add",
        }
        rows = generate_web_events(200, CUSTOMER_IDS, PRODUCT_IDS)
        for row in rows:
            assert row["event_type"] in valid_types


class TestInventorySnapshotGeneration:
    def test_returns_correct_count(self):
        rows = generate_inventory_snapshots(50, PRODUCT_IDS)
        assert len(rows) == 50

    def test_current_stock_non_negative(self):
        rows = generate_inventory_snapshots(100, PRODUCT_IDS)
        for row in rows:
            assert int(row["current_stock"]) >= 0

    def test_reserved_stock_not_exceeding_current(self):
        rows = generate_inventory_snapshots(100, PRODUCT_IDS)
        for row in rows:
            assert int(row["reserved_stock"]) <= int(row["current_stock"])


class TestDeterministicSeed:
    def test_same_seed_produces_same_data(self):
        rows_a = generate_customers(10)
        rows_b = generate_customers(10)
        assert [r["customer_id"] for r in rows_a] == [r["customer_id"] for r in rows_b]
