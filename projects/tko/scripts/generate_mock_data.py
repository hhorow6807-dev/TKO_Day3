"""
generate_mock_data.py

Generates mock banking datasets for the Agentic Fraud Triage demo and uploads
them to UC Volume: test_harness_catalog.tko.fraud_raw_files

Datasets:
  - transactions.csv   (~100k rows)
  - login_logs.csv     (~50k rows)
  - fraud_signatures.json (~1k entries)

Run locally with Databricks Connect:
  databricks-connect configure  # or set DATABRICKS_HOST / DATABRICKS_TOKEN
  pip install faker databricks-sdk
  python scripts/generate_mock_data.py

Or as a Databricks job (spark_python_task), same command.
"""

import csv
import json
import math
import os
import random
import tempfile
import uuid
from datetime import datetime, timedelta, timezone

from faker import Faker
from databricks.sdk import WorkspaceClient

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
CATALOG = "test_harness_catalog"
SCHEMA = "tko"
VOLUME = "fraud_raw_files"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

N_USERS = 5_000
N_TRANSACTIONS = 100_000
N_LOGIN_EVENTS = 50_000
N_FRAUD_SIGNATURES = 1_000

SEED = 42
random.seed(SEED)
fake = Faker()
Faker.seed(SEED)

NOW = datetime.now(timezone.utc)
WINDOW_DAYS = 90  # generate data covering the last 90 days


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def rand_ts(days_back: int = WINDOW_DAYS) -> datetime:
    delta = timedelta(seconds=random.randint(0, days_back * 86400))
    return NOW - delta


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    R = 6371
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2) ** 2
    return 2 * R * math.asin(math.sqrt(a))


def rand_ip() -> str:
    return fake.ipv4_public()


def rand_geo():
    return round(random.uniform(-60, 70), 5), round(random.uniform(-140, 140), 5)


def masked_card() -> str:
    last4 = random.randint(1000, 9999)
    return f"****-****-****-{last4}"


# ---------------------------------------------------------------------------
# User pool
# ---------------------------------------------------------------------------
print(f"Generating {N_USERS} users...")
users = []
for _ in range(N_USERS):
    home_lat, home_lon = rand_geo()
    users.append({
        "user_id": str(uuid.uuid4()),
        "home_lat": home_lat,
        "home_lon": home_lon,
        "home_ip": rand_ip(),
        "card": masked_card(),
    })

user_ids = [u["user_id"] for u in users]


# ---------------------------------------------------------------------------
# Fraud scenario injection helpers
# ---------------------------------------------------------------------------
# Track which users will have fraud scenarios injected so we can reference
# their events when building login_logs and transactions.
fraud_users = random.sample(users, k=min(500, N_USERS))  # ~10% fraud rate

# Map user_id -> injected IP and timestamp for cross-dataset consistency
account_takeover_map: dict = {}   # user_id -> {new_ip, mfa_ts, wire_ts}
impossible_travel_map: dict = {}  # user_id -> [(lat1,lon1,ts1),(lat2,lon2,ts2)]

for u in fraud_users[:250]:
    # Account takeover scenario:
    # 1. MFA change at T0
    # 2. IP changes at T0 (same moment)
    # 3. Wire > $10k at T0 + random minutes
    t0 = rand_ts(30)
    account_takeover_map[u["user_id"]] = {
        "new_ip": rand_ip(),
        "mfa_ts": t0,
        "wire_ts": t0 + timedelta(minutes=random.randint(5, 55)),
        "amount": round(random.uniform(10_001, 95_000), 2),
    }

for u in fraud_users[250:]:
    # Impossible travel scenario:
    # Login from city A, then login 8 minutes later from 5000+ km away
    t0 = rand_ts(30)
    lat1, lon1 = rand_geo()
    # Place second login far from first
    lat2 = lat1 + random.uniform(40, 60) * random.choice([-1, 1])
    lon2 = lon1 + random.uniform(60, 100) * random.choice([-1, 1])
    lat2 = max(-85, min(85, lat2))
    lon2 = max(-180, min(180, lon2))
    impossible_travel_map[u["user_id"]] = [
        (lat1, lon1, rand_ip(), t0),
        (lat2, lon2, rand_ip(), t0 + timedelta(minutes=random.randint(5, 9))),
    ]


# ---------------------------------------------------------------------------
# Generate transactions.csv
# ---------------------------------------------------------------------------
CHANNELS = ["mobile", "web", "atm", "branch", "api"]
TX_TYPES = ["purchase", "purchase", "purchase", "wire", "withdrawal", "transfer"]
MERCHANTS = [fake.company() for _ in range(500)]

print(f"Generating {N_TRANSACTIONS} transactions...")
transactions = []

# First: inject account-takeover wire transactions
for uid, scenario in account_takeover_map.items():
    # Wire goes out from the account's home IP (legitimate session that was hijacked).
    # The ATTACKER logged in from new_ip and changed MFA — the wire itself still
    # originates from the victim's home IP, but a recent login from new_ip differs → ip_changed_recently=True.
    home_ip = next(u["home_ip"] for u in users if u["user_id"] == uid)
    transactions.append({
        "transaction_id": str(uuid.uuid4()),
        "user_id": uid,
        "amount": scenario["amount"],
        "merchant_id": str(uuid.uuid4()),
        "timestamp": scenario["wire_ts"].isoformat(),
        "channel": "web",
        "ip_address": home_ip,
        "transaction_type": "wire",
        "card_number": next(u["card"] for u in users if u["user_id"] == uid),
        "currency": "USD",
    })

# Fill remainder with normal transactions
while len(transactions) < N_TRANSACTIONS:
    u = random.choice(users)
    ts = rand_ts()
    transactions.append({
        "transaction_id": str(uuid.uuid4()),
        "user_id": u["user_id"],
        "amount": round(random.expovariate(1 / 150), 2),  # right-skewed, avg ~$150
        "merchant_id": random.choice(MERCHANTS),
        "timestamp": ts.isoformat(),
        "channel": random.choice(CHANNELS),
        "ip_address": u["home_ip"] if random.random() < 0.85 else rand_ip(),
        "transaction_type": random.choice(TX_TYPES),
        "card_number": u["card"],
        "currency": "USD",
    })

random.shuffle(transactions)

TX_FIELDS = [
    "transaction_id", "user_id", "amount", "merchant_id", "timestamp",
    "channel", "ip_address", "transaction_type", "card_number", "currency",
]


# ---------------------------------------------------------------------------
# Generate login_logs.csv
# ---------------------------------------------------------------------------
print(f"Generating {N_LOGIN_EVENTS} login events...")
login_logs = []

# Inject: account-takeover MFA events
for uid, scenario in account_takeover_map.items():
    u = next(u for u in users if u["user_id"] == uid)
    # Normal login just before takeover
    login_logs.append({
        "log_id": str(uuid.uuid4()),
        "user_id": uid,
        "ip_address": u["home_ip"],
        "timestamp": (scenario["mfa_ts"] - timedelta(hours=random.randint(1, 12))).isoformat(),
        "geolocation_lat": u["home_lat"],
        "geolocation_lon": u["home_lon"],
        "mfa_change_flag": False,
        "device_id": str(uuid.uuid4()),
        "login_success": True,
    })
    # Attacker login with MFA change
    login_logs.append({
        "log_id": str(uuid.uuid4()),
        "user_id": uid,
        "ip_address": scenario["new_ip"],
        "timestamp": scenario["mfa_ts"].isoformat(),
        "geolocation_lat": round(random.uniform(-60, 70), 5),
        "geolocation_lon": round(random.uniform(-140, 140), 5),
        "mfa_change_flag": True,
        "device_id": str(uuid.uuid4()),
        "login_success": True,
    })

# Inject: impossible travel events
for uid, legs in impossible_travel_map.items():
    for lat, lon, ip, ts in legs:
        login_logs.append({
            "log_id": str(uuid.uuid4()),
            "user_id": uid,
            "ip_address": ip,
            "timestamp": ts.isoformat(),
            "geolocation_lat": lat,
            "geolocation_lon": lon,
            "mfa_change_flag": False,
            "device_id": str(uuid.uuid4()),
            "login_success": True,
        })

# Fill remainder with normal logins
while len(login_logs) < N_LOGIN_EVENTS:
    u = random.choice(users)
    ts = rand_ts()
    jitter_lat = u["home_lat"] + random.uniform(-0.5, 0.5)
    jitter_lon = u["home_lon"] + random.uniform(-0.5, 0.5)
    login_logs.append({
        "log_id": str(uuid.uuid4()),
        "user_id": u["user_id"],
        "ip_address": u["home_ip"] if random.random() < 0.9 else rand_ip(),
        "timestamp": ts.isoformat(),
        "geolocation_lat": round(jitter_lat, 5),
        "geolocation_lon": round(jitter_lon, 5),
        "mfa_change_flag": random.random() < 0.01,  # 1% normal MFA changes
        "device_id": str(uuid.uuid4()),
        "login_success": random.random() > 0.05,
    })

random.shuffle(login_logs)

LOGIN_FIELDS = [
    "log_id", "user_id", "ip_address", "timestamp",
    "geolocation_lat", "geolocation_lon", "mfa_change_flag",
    "device_id", "login_success",
]


# ---------------------------------------------------------------------------
# Generate fraud_signatures.json
# ---------------------------------------------------------------------------
print(f"Generating {N_FRAUD_SIGNATURES} fraud signatures...")

FRAUD_TYPES = [
    "Account Takeover + Mule Transfer",
    "Impossible Travel",
    "Card Not Present Fraud",
    "Synthetic Identity",
    "SIM Swap + Wire",
    "Credential Stuffing",
    "Money Laundering — Structuring",
    "Authorized Push Payment",
]

PATTERN_TEMPLATES = [
    "IP change within {h}h of wire transfer over ${k}k",
    "MFA device change followed by high-value withdrawal within {h}h",
    "Geolocation jump of over {miles} miles in under {min} minutes",
    "Rapid consecutive failed logins followed by successful login from new device",
    "Multiple small transactions just under reporting threshold ({k}k)",
    "New payee added and immediate large transfer",
    "Card used in {n} countries within {h}h",
    "Login from anonymizing proxy followed by account changes",
    "High-velocity transactions from single merchant_id",
    "SIM swap event correlated with banking login within {h}h",
]

signatures = []
for i in range(N_FRAUD_SIGNATURES):
    fraud_type = random.choice(FRAUD_TYPES)
    template = random.choice(PATTERN_TEMPLATES)
    description = template.format(
        h=random.randint(1, 24),
        k=random.randint(5, 50),
        miles=random.randint(300, 5000),
        min=random.randint(5, 30),
        n=random.randint(2, 5),
    )
    # Mock embedding: 1536-dim float vector (same dim as text-embedding-ada-002)
    embedding = [round(random.gauss(0, 1), 6) for _ in range(1536)]
    signatures.append({
        "signature_id": f"SIG-{i:05d}",
        "known_fraud_type": fraud_type,
        "pattern_description": description,
        "pattern_embedding": embedding,
        "severity": random.choice(["LOW", "MEDIUM", "HIGH", "CRITICAL"]),
        "confirmed_cases": random.randint(1, 10_000),
    })


# ---------------------------------------------------------------------------
# Write files to temp dir, then upload to UC Volume
# ---------------------------------------------------------------------------
def write_csv(rows: list[dict], fields: list[str], path: str):
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    size_mb = os.path.getsize(path) / 1_048_576
    print(f"  Written {len(rows):,} rows -> {path} ({size_mb:.1f} MB)")


def write_json(records: list[dict], path: str):
    # Write as JSON Lines for easy Spark ingestion
    with open(path, "w") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")
    size_mb = os.path.getsize(path) / 1_048_576
    print(f"  Written {len(records):,} records -> {path} ({size_mb:.1f} MB)")


def upload_to_volume(w: WorkspaceClient, local_path: str, volume_path: str):
    remote = f"{volume_path}/{os.path.basename(local_path)}"
    print(f"  Uploading {os.path.basename(local_path)} -> {remote} ...")
    with open(local_path, "rb") as f:
        w.files.upload(remote, f, overwrite=True)
    print(f"  Done.")


print("\nWriting files to temp directory...")
with tempfile.TemporaryDirectory() as tmpdir:
    tx_path = os.path.join(tmpdir, "transactions.csv")
    login_path = os.path.join(tmpdir, "login_logs.csv")
    sig_path = os.path.join(tmpdir, "fraud_signatures.jsonl")

    write_csv(transactions, TX_FIELDS, tx_path)
    write_csv(login_logs, LOGIN_FIELDS, login_path)
    write_json(signatures, sig_path)

    print("\nConnecting to Databricks workspace...")
    w = WorkspaceClient(profile="test-harness")

    # Ensure volume exists
    print(f"Ensuring volume {CATALOG}.{SCHEMA}.{VOLUME} exists...")
    try:
        w.volumes.read(f"{CATALOG}.{SCHEMA}.{VOLUME}")
        print("  Volume already exists.")
    except Exception:
        print("  Creating volume...")
        from databricks.sdk.service.catalog import VolumeType
        w.volumes.create(
            catalog_name=CATALOG,
            schema_name=SCHEMA,
            name=VOLUME,
            volume_type=VolumeType.MANAGED,
        )
        print("  Volume created.")

    print(f"\nUploading to {VOLUME_PATH} ...")
    upload_to_volume(w, tx_path, VOLUME_PATH)
    upload_to_volume(w, login_path, VOLUME_PATH)
    upload_to_volume(w, sig_path, VOLUME_PATH)

print("\nAll done! Files available at:")
print(f"  {VOLUME_PATH}/transactions.csv")
print(f"  {VOLUME_PATH}/login_logs.csv")
print(f"  {VOLUME_PATH}/fraud_signatures.jsonl")
print("\nFraud scenarios injected:")
print(f"  Account takeover (MFA + wire):  {len(account_takeover_map):,} users")
print(f"  Impossible travel:              {len(impossible_travel_map):,} users")
print(f"  Total fraud-flagged users:      {len(fraud_users):,} / {N_USERS:,} ({100*len(fraud_users)/N_USERS:.0f}%)")
