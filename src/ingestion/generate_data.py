"""
Synthetic E-Commerce Data Generator

Generates consistent synthetic datasets with reproducible random seeds:
- customers (customer_id, country)
- products (product_id, product_name, category)
- orders (order_id, customer_id, order_date, status, total_amount)
- order_items (order_id, product_id, quantity, unit_price)

Includes controlled, counted anomalies (duplicates, invalid dates, negative amounts)
to facilitate testing of downstream data quality validation.
"""

import argparse
import csv
import logging
from datetime import datetime, timedelta
from pathlib import Path
import random
from typing import Dict, List, Tuple

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("generate_data")

DEFAULT_CATEGORIES = [
    ("Electronics", ["Wireless Headphones", "Smart Watch", "Bluetooth Speaker", "USB-C Hub", "Power Bank"]),
    ("Clothing", ["Cotton T-Shirt", "Slim Jeans", "Hoodie Jacket", "Running Shoes", "Winter Beanie"]),
    ("Home & Kitchen", ["Coffee Maker", "Blender", "Ceramic Mug", "Chef Knife", "Non-Stick Pan"]),
    ("Books", ["Data Engineering Guide", "Python Cookbook", "System Design Primer", "SQL Handbook", "Cloud Patterns"]),
    ("Sports", ["Yoga Mat", "Dumbbell Set", "Water Bottle", "Jump Rope", "Cycling Gloves"]),
]

COUNTRIES = ["FR", "DE", "GB", "US", "ES", "IT", "BE", "NL", "CH", "CA"]
ORDER_STATUSES = ["COMPLETED", "PENDING", "CANCELLED", "SHIPPED", "REFUNDED"]


def generate_customers(num_customers: int) -> List[Dict[str, str]]:
    """Generate customer profiles."""
    customers = []
    for i in range(1, num_customers + 1):
        customers.append({
            "customer_id": f"CUST-{i:05d}",
            "country": random.choice(COUNTRIES),
        })
    return customers


def generate_products(num_products: int) -> Tuple[List[Dict[str, str]], Dict[str, float]]:
    """Generate products and reference price catalogue."""
    products = []
    prices = {}
    prod_counter = 1
    
    while prod_counter <= num_products:
        category, sample_names = random.choice(DEFAULT_CATEGORIES)
        base_name = random.choice(sample_names)
        prod_id = f"PROD-{prod_counter:04d}"
        prod_name = f"{base_name} #{prod_counter}"
        unit_price = round(random.uniform(5.0, 250.0), 2)
        
        products.append({
            "product_id": prod_id,
            "product_name": prod_name,
            "category": category,
        })
        prices[prod_id] = unit_price
        prod_counter += 1

    return products, prices


def generate_orders_and_items(
    num_orders: int,
    customers: List[Dict[str, str]],
    products: List[Dict[str, str]],
    prices: Dict[str, float],
    anomaly_rate: float,
) -> Tuple[List[Dict[str, str]], List[Dict[str, str]], Dict[str, int]]:
    """
    Generate orders and order_items with controlled anomalies.
    
    Anomalies injected:
    - duplicate_orders: duplicate order_id inserted
    - invalid_dates: malformed date strings
    - negative_or_zero_amounts: order total_amount <= 0
    - negative_or_zero_quantities: order_item quantity <= 0
    - orphan_customers: customer_id that does not exist in customers table
    """
    orders = []
    order_items = []
    
    anomaly_counts = {
        "duplicate_orders": 0,
        "invalid_dates": 0,
        "negative_or_zero_amounts": 0,
        "negative_or_zero_quantities": 0,
        "orphan_customers": 0,
    }

    start_date = datetime(2026, 1, 1)
    customer_ids = [c["customer_id"] for c in customers]
    product_ids = [p["product_id"] for p in products]

    for i in range(1, num_orders + 1):
        order_id = f"ORD-{i:06d}"
        
        # Decide customer (potential orphan anomaly)
        if random.random() < anomaly_rate:
            customer_id = "CUST-99999"  # Non-existent customer
            anomaly_counts["orphan_customers"] += 1
        else:
            customer_id = random.choice(customer_ids)

        # Decide order date (potential invalid date anomaly)
        if random.random() < anomaly_rate:
            order_date_str = random.choice(["2026-02-31", "INVALID_DATE", "9999-99-99", "2026/13/45"])
            anomaly_counts["invalid_dates"] += 1
        else:
            random_days = random.randint(0, 300)
            random_seconds = random.randint(0, 86399)
            order_date = start_date + timedelta(days=random_days, seconds=random_seconds)
            order_date_str = order_date.strftime("%Y-%m-%d %H:%M:%S")

        status = random.choice(ORDER_STATUSES)

        # Generate items for this order
        num_items = random.randint(1, 4)
        order_total = 0.0
        selected_prods = random.sample(product_ids, k=min(num_items, len(product_ids)))

        for prod_id in selected_prods:
            unit_price = prices[prod_id]
            quantity = random.randint(1, 5)

            # Potential quantity anomaly
            if random.random() < anomaly_rate:
                quantity = random.choice([-1, 0, -5])
                anomaly_counts["negative_or_zero_quantities"] += 1

            order_items.append({
                "order_id": order_id,
                "product_id": prod_id,
                "quantity": str(quantity),
                "unit_price": f"{unit_price:.2f}",
            })
            order_total += quantity * unit_price

        # Potential order total_amount anomaly
        if random.random() < anomaly_rate:
            final_total = random.choice([-50.0, 0.0, -125.75])
            anomaly_counts["negative_or_zero_amounts"] += 1
        else:
            final_total = max(round(order_total, 2), 0.01)

        order_record = {
            "order_id": order_id,
            "customer_id": customer_id,
            "order_date": order_date_str,
            "status": status,
            "total_amount": f"{final_total:.2f}",
        }
        orders.append(order_record)

        # Potential duplicate order anomaly
        if random.random() < anomaly_rate:
            orders.append(dict(order_record))
            anomaly_counts["duplicate_orders"] += 1

    return orders, order_items, anomaly_counts


def write_csv(data: List[Dict[str, str]], fieldnames: List[str], output_path: Path) -> None:
    """Write list of dictionaries to a CSV file."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)
    logger.info("Successfully wrote %d rows to %s", len(data), output_path)


def generate_all_data(
    output_dir: str = "data/raw",
    num_orders: int = 500,
    num_customers: int = 100,
    num_products: int = 30,
    anomaly_rate: float = 0.05,
    seed: int = 42,
) -> Dict[str, int]:
    """Generate all synthetic data entities and write CSV files to output_dir."""
    random.seed(seed)
    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    customers = generate_customers(num_customers)
    products, prices = generate_products(num_products)
    orders, order_items, anomaly_counts = generate_orders_and_items(
        num_orders, customers, products, prices, anomaly_rate
    )

    write_csv(customers, ["customer_id", "country"], out_path / "customers.csv")
    write_csv(products, ["product_id", "product_name", "category"], out_path / "products.csv")
    write_csv(orders, ["order_id", "customer_id", "order_date", "status", "total_amount"], out_path / "orders.csv")
    write_csv(order_items, ["order_id", "product_id", "quantity", "unit_price"], out_path / "order_items.csv")

    return {
        "customers": len(customers),
        "products": len(products),
        "orders": len(orders),
        "order_items": len(order_items),
        **anomaly_counts,
    }


def main():
    parser = argparse.ArgumentParser(description="Synthetic E-Commerce Data Generator")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    parser.add_argument("--orders", type=int, default=1000, help="Number of primary orders to generate")
    parser.add_argument("--customers", type=int, default=200, help="Number of customers")
    parser.add_argument("--products", type=int, default=50, help="Number of products")
    parser.add_argument("--anomaly-rate", type=float, default=0.03, help="Fraction of anomalies injected (~0.03 = 3%)")
    parser.add_argument("--output-dir", type=str, default="data/raw", help="Target output directory for CSV files")
    args = parser.parse_args()

    random.seed(args.seed)
    output_dir = Path(args.output_dir)

    logger.info("Starting data generation with seed=%d, orders=%d, customers=%d, products=%d",
                args.seed, args.orders, args.customers, args.products)

    customers = generate_customers(args.customers)
    products, prices = generate_products(args.products)
    orders, order_items, anomaly_counts = generate_orders_and_items(
        args.orders, customers, products, prices, args.anomaly_rate
    )

    write_csv(customers, ["customer_id", "country"], output_dir / "customers.csv")
    write_csv(products, ["product_id", "product_name", "category"], output_dir / "products.csv")
    write_csv(orders, ["order_id", "customer_id", "order_date", "status", "total_amount"], output_dir / "orders.csv")
    write_csv(order_items, ["order_id", "product_id", "quantity", "unit_price"], output_dir / "order_items.csv")

    logger.info("=== Data Generation Summary ===")
    logger.info("Total customers generated: %d", len(customers))
    logger.info("Total products generated: %d", len(products))
    logger.info("Total orders generated (including duplicates): %d", len(orders))
    logger.info("Total order_items generated: %d", len(order_items))
    logger.info("=== Controlled Anomalies Injected ===")
    for anomaly_type, count in anomaly_counts.items():
        logger.info(" - %s: %d", anomaly_type, count)


if __name__ == "__main__":
    main()

