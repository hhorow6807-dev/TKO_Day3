#!/usr/bin/env python3
"""
Seed Lakebase tables with realistic test data.

Populates `customers` and `orders` tables in a Lakebase Autoscale endpoint
with configurable scale. Uses only the Python standard library (no Faker/dbldatagen)
so it runs locally without Spark.

Usage:
    # Default: 1K customers + 10K orders
    DATABRICKS_CONFIG_PROFILE=test-harness python3 scripts/seed_lakebase.py

    # 5x scale: 5K customers + 50K orders
    DATABRICKS_CONFIG_PROFILE=test-harness python3 scripts/seed_lakebase.py --scale 5

    # Custom batch size
    DATABRICKS_CONFIG_PROFILE=test-harness python3 scripts/seed_lakebase.py --scale 10 --batch-size 1000
"""
import argparse
import os
import random
import subprocess
import sys
import time
from datetime import datetime, timedelta

import psycopg
from databricks.sdk import WorkspaceClient

# --- Configuration ---
PROJECT_NAME = os.environ.get("TEST_HARNESS_LAKEBASE_PROJECT", "test-harness-db")
BRANCH = os.environ.get("TEST_HARNESS_LAKEBASE_BRANCH", "production")
ENDPOINT = os.environ.get("TEST_HARNESS_LAKEBASE_ENDPOINT", "primary")
DATABASE = os.environ.get("TEST_HARNESS_LAKEBASE_DATABASE", "databricks_postgres")

_ENDPOINT_PATH = f"projects/{PROJECT_NAME}/branches/{BRANCH}/endpoints/{ENDPOINT}"

# --- Name lists for realistic data ---
FIRST_NAMES = [
    "James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda",
    "David", "Elizabeth", "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica",
    "Thomas", "Sarah", "Charles", "Karen", "Christopher", "Lisa", "Daniel", "Nancy",
    "Matthew", "Betty", "Anthony", "Margaret", "Mark", "Sandra", "Donald", "Ashley",
    "Steven", "Dorothy", "Paul", "Kimberly", "Andrew", "Emily", "Joshua", "Donna",
    "Kenneth", "Michelle", "Kevin", "Carol", "Brian", "Amanda", "George", "Melissa",
    "Timothy", "Deborah",
]

LAST_NAMES = [
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis",
    "Rodriguez", "Martinez", "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson",
    "Thomas", "Taylor", "Moore", "Jackson", "Martin", "Lee", "Perez", "Thompson",
    "White", "Harris", "Sanchez", "Clark", "Ramirez", "Lewis", "Robinson", "Walker",
    "Young", "Allen", "King", "Wright", "Scott", "Torres", "Nguyen", "Hill",
    "Flores", "Green", "Adams", "Nelson", "Baker", "Hall", "Rivera", "Campbell",
    "Mitchell", "Carter",
]

PRODUCT_ADJECTIVES = [
    "Premium", "Classic", "Ultra", "Pro", "Essential", "Deluxe", "Standard",
    "Advanced", "Elite", "Basic", "Supreme", "Compact", "Eco", "Smart", "Turbo",
]

PRODUCT_NOUNS = [
    "Widget", "Gadget", "Device", "Tool", "Sensor", "Module", "Unit", "Kit",
    "Pack", "Set", "System", "Board", "Cable", "Adapter", "Controller",
    "Monitor", "Display", "Speaker", "Camera", "Charger", "Battery", "Case",
    "Cover", "Stand", "Mount", "Dock", "Hub", "Switch", "Router", "Drive",
]

SEGMENTS = ["Consumer", "Corporate", "Enterprise"]
SEGMENT_WEIGHTS = [60, 30, 10]

REGIONS = ["Northeast", "Southeast", "Midwest", "West", "Northwest"]

STATUSES = ["completed", "processing", "shipped", "cancelled", "returned"]
STATUS_WEIGHTS = [70, 10, 10, 7, 3]


# --- DNS resolution (same as benchmark) ---
def resolve_host(hostname):
    """Resolve hostname to IP, using dig as fallback for macOS DNS issues."""
    try:
        result = subprocess.run(
            ["dig", "+short", hostname],
            capture_output=True, text=True, timeout=10,
        )
        ips = [line.strip() for line in result.stdout.strip().split("\n") if line.strip()]
        ipv4 = [ip for ip in ips if all(c.isdigit() or c == "." for c in ip)]
        if ipv4:
            return ipv4[0]
    except (subprocess.TimeoutExpired, FileNotFoundError):
        pass

    import socket
    try:
        return socket.gethostbyname(hostname)
    except socket.gaierror:
        return None


# --- Connection ---
def get_connection():
    """Connect to Lakebase endpoint. Returns psycopg connection."""
    w = WorkspaceClient()

    print("Resolving endpoint...")
    endpoint_resp = w.api_client.do(
        "GET",
        f"/api/2.0/postgres/projects/{PROJECT_NAME}/branches/{BRANCH}/endpoints/{ENDPOINT}",
    )
    host = endpoint_resp["status"]["hosts"]["host"]
    state = endpoint_resp["status"]["current_state"]
    print(f"  Endpoint: {host} (state: {state})")

    print("Resolving DNS...")
    hostaddr = resolve_host(host)
    if not hostaddr:
        raise RuntimeError(f"DNS resolution failed for {host}. Try: dig +short {host}")
    print(f"  Resolved: {hostaddr}")

    print("Generating credential...")
    cred_resp = w.api_client.do(
        "POST",
        "/api/2.0/postgres/credentials",
        body={"endpoint": _ENDPOINT_PATH},
    )
    token = cred_resp["token"]
    user = w.current_user.me().user_name
    print(f"  User: {user}")

    print("Connecting...")
    conn = psycopg.connect(
        host=host,
        hostaddr=hostaddr,
        dbname=DATABASE,
        user=user,
        password=token,
        sslmode="require",
    )
    print("  Connected.")
    return conn


# --- Schema creation ---
def create_tables(conn):
    """Create customers and orders tables if they don't exist."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS customers (
                customer_id SERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                email VARCHAR(200),
                segment VARCHAR(50),
                region VARCHAR(50),
                created_at TIMESTAMP DEFAULT NOW()
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                order_id SERIAL PRIMARY KEY,
                customer_id INTEGER REFERENCES customers(customer_id),
                product_name VARCHAR(200),
                quantity INTEGER,
                total NUMERIC(10,2),
                order_date DATE,
                status VARCHAR(50)
            )
        """)
    conn.commit()
    print("  Tables ensured (CREATE IF NOT EXISTS).")


# --- Data generation ---
def weighted_choice(values, weights):
    """Random weighted choice using cumulative weights."""
    return random.choices(values, weights=weights, k=1)[0]


def generate_customers(n):
    """Generate n customer tuples: (name, email, segment, region, created_at)."""
    now = datetime.now()
    rows = []
    for _ in range(n):
        first = random.choice(FIRST_NAMES)
        last = random.choice(LAST_NAMES)
        name = f"{first} {last}"
        email = f"{first.lower()}.{last.lower()}{random.randint(1, 999)}@example.com"
        segment = weighted_choice(SEGMENTS, SEGMENT_WEIGHTS)
        region = random.choice(REGIONS)
        created_at = now - timedelta(days=random.randint(0, 180), seconds=random.randint(0, 86400))
        rows.append((name, email, segment, region, created_at))
    return rows


def generate_orders(n, max_customer_id):
    """Generate n order tuples: (customer_id, product_name, quantity, total, order_date, status)."""
    now = datetime.now()
    rows = []
    for _ in range(n):
        customer_id = random.randint(1, max_customer_id)
        adj = random.choice(PRODUCT_ADJECTIVES)
        noun = random.choice(PRODUCT_NOUNS)
        product_name = f"{adj} {noun}"
        quantity = random.randint(1, 10)
        total = round(random.uniform(5.00, 2500.00), 2)
        order_date = (now - timedelta(days=random.randint(0, 180))).date()
        status = weighted_choice(STATUSES, STATUS_WEIGHTS)
        rows.append((customer_id, product_name, quantity, total, order_date, status))
    return rows


# --- Batch insert ---
def insert_batch(conn, table, columns, rows, batch_size, label):
    """Insert rows in batches using executemany."""
    placeholders = ", ".join(["%s"] * len(columns))
    col_names = ", ".join(columns)
    sql = f"INSERT INTO {table} ({col_names}) VALUES ({placeholders})"

    total = len(rows)
    inserted = 0
    with conn.cursor() as cur:
        for start in range(0, total, batch_size):
            batch = rows[start:start + batch_size]
            cur.executemany(sql, batch)
            conn.commit()
            inserted += len(batch)
            if inserted % (batch_size * 2) == 0 or inserted == total:
                print(f"    {label}: {inserted:,}/{total:,} rows inserted")

    return inserted


# --- Main ---
def main():
    parser = argparse.ArgumentParser(description="Seed Lakebase tables with test data")
    parser.add_argument(
        "--scale", type=int, default=1,
        help="Scale factor: 1 = 1K customers + 10K orders (default: 1)",
    )
    parser.add_argument(
        "--batch-size", type=int, default=500,
        help="Rows per INSERT batch (default: 500)",
    )
    args = parser.parse_args()

    num_customers = args.scale * 1000
    num_orders = args.scale * 10000

    print(f"Lakebase Seed Script")
    print(f"  Scale: {args.scale}x ({num_customers:,} customers, {num_orders:,} orders)")
    print(f"  Batch size: {args.batch_size}")
    print()

    # Connect
    conn = get_connection()
    print()

    # Ensure tables exist
    print("Ensuring schema...")
    create_tables(conn)
    print()

    # Truncate (orders first due to FK)
    print("Truncating existing data...")
    with conn.cursor() as cur:
        cur.execute("TRUNCATE orders CASCADE")
        cur.execute("TRUNCATE customers CASCADE")
    conn.commit()
    print("  Truncated orders and customers.")
    print()

    # Generate and insert customers
    print(f"Generating {num_customers:,} customers...")
    t0 = time.perf_counter()
    customer_rows = generate_customers(num_customers)
    gen_time = time.perf_counter() - t0
    print(f"  Generated in {gen_time:.1f}s")

    print(f"Inserting customers...")
    t0 = time.perf_counter()
    insert_batch(
        conn, "customers",
        ["name", "email", "segment", "region", "created_at"],
        customer_rows, args.batch_size, "customers",
    )
    insert_time = time.perf_counter() - t0
    print(f"  Inserted in {insert_time:.1f}s")
    print()

    # Get actual max customer_id
    with conn.cursor() as cur:
        cur.execute("SELECT MAX(customer_id) FROM customers")
        max_cust_id = cur.fetchone()[0]
    print(f"  Max customer_id: {max_cust_id}")

    # Generate and insert orders
    print(f"Generating {num_orders:,} orders...")
    t0 = time.perf_counter()
    order_rows = generate_orders(num_orders, max_cust_id)
    gen_time = time.perf_counter() - t0
    print(f"  Generated in {gen_time:.1f}s")

    print(f"Inserting orders...")
    t0 = time.perf_counter()
    insert_batch(
        conn, "orders",
        ["customer_id", "product_name", "quantity", "total", "order_date", "status"],
        order_rows, args.batch_size, "orders",
    )
    insert_time = time.perf_counter() - t0
    print(f"  Inserted in {insert_time:.1f}s")
    print()

    # Verification
    print("Verifying...")
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM customers")
        cust_count = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM orders")
        order_count = cur.fetchone()[0]

    print(f"  customers: {cust_count:,} rows")
    print(f"  orders:    {order_count:,} rows")

    conn.close()

    print()
    print("Seed complete.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
