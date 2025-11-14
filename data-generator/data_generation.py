import time
import psycopg2
from decimal import Decimal, ROUND_DOWN
from faker import Faker
import random
import argparse
import sys
import os
from dotenv import load_dotenv

load_dotenv()

# -----------------------------
# Project configuration (safe to hardcode here)
# -----------------------------
NUM_CUSTOMERS = 10
ACCOUNTS_PER_CUSTOMER = 2
NUM_TRANSACTIONS = 50
MAX_TXN_AMOUNT = 1000.00
CURRENCY = "USD"

# Non-zero initial balances
INITIAL_BALANCE_MIN = Decimal("10.00")
INITIAL_BALANCE_MAX = Decimal("1000.00")

# Loop config
DEFAULT_LOOP = True
SLEEP_SECONDS = 2

# CLI override (run once mode)
parser = argparse.ArgumentParser(description="Run fake data generator")
parser.add_argument("--once", action="store_true", help="Run a single iteration and exit")
args = parser.parse_args()
LOOP = not args.once and DEFAULT_LOOP

# -----------------------------
# Helpers
# -----------------------------
fake = Faker()
# Reset unique email generator to avoid running out of unique emails
fake.unique.clear()

def random_money(min_val: Decimal, max_val: Decimal) -> Decimal:
    val = Decimal(str(random.uniform(float(min_val), float(max_val))))
    return val.quantize(Decimal("0.01"), rounding=ROUND_DOWN)

# -----------------------------
# Connect to Postgres
# -----------------------------
try:
    postgres_host = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port = os.getenv("POSTGRES_PORT", "5432")
    postgres_db = os.getenv("POSTGRES_DB", "banking")
    postgres_user = os.getenv("POSTGRES_USER", "postgres")
    postgres_password = os.getenv("POSTGRES_PASSWORD", "postgres")
    
    print(f"Connecting to PostgreSQL: {postgres_user}@{postgres_host}:{postgres_port}/{postgres_db}")
    
    conn = psycopg2.connect(
        host=postgres_host,
        port=postgres_port,
        dbname=postgres_db,
        user=postgres_user,
        password=postgres_password,
    )
    conn.autocommit = True
    cur = conn.cursor()
    print("✅ Connected to PostgreSQL successfully")
except psycopg2.Error as e:
    print(f"❌ Failed to connect to PostgreSQL: {e}")
    print(f"   Error details: {e.pgcode} - {e.pgerror}")
    sys.exit(1)
except Exception as e:
    print(f"❌ Unexpected connection error: {e}")
    sys.exit(1)

# -----------------------------
# Core generation logic (one iteration)
# -----------------------------
def run_iteration():
    try:
        # Reset unique email generator at start of each iteration to avoid collisions
        fake.unique.clear()
        customer = []
        # 1. Generate customers
        for _ in range(NUM_CUSTOMERS):
            first_name = fake.first_name()
            last_name = fake.last_name()
            full_name = f"{first_name} {last_name}"
            # Use timestamp + random to ensure unique emails
            email = f"{fake.user_name()}{random.randint(1000, 9999)}@{fake.domain_name()}"

            cur.execute(
                "INSERT INTO customer (name, email) VALUES (%s, %s) RETURNING id",
                (full_name, email),
            )
            customer_id = cur.fetchone()[0]
            customer.append(customer_id)

        # 2. Generate accounts
        accounts = []
        for customer_id in customer:
            for _ in range(ACCOUNTS_PER_CUSTOMER):
                initial_balance = random_money(INITIAL_BALANCE_MIN, INITIAL_BALANCE_MAX)
                cur.execute(
                    "INSERT INTO accounts (customer_id, balance, currency) VALUES (%s, %s, %s) RETURNING id",
                    (customer_id, initial_balance, CURRENCY),
                )
                account_id = cur.fetchone()[0]
                accounts.append(account_id)

        # 3. Generate transactions
        if len(accounts) == 0:
            print("⚠️  No accounts created, skipping transactions")
            return

        txn_types = ["DEPOSIT", "WITHDRAWAL", "TRANSFER"]
        transactions_created = 0
        for _ in range(NUM_TRANSACTIONS):
            account_id = random.choice(accounts)
            txn_type = random.choice(txn_types)
            amount = round(random.uniform(1, MAX_TXN_AMOUNT), 2)
            
            # RELATED_ACCOUNT_ID is NOT NULL, so we need to provide a value
            # For TRANSFER, use a different account; for others, use the same account
            if txn_type == "TRANSFER" and len(accounts) > 1:
                related_account = random.choice([a for a in accounts if a != account_id])
            else:
                # For DEPOSIT and WITHDRAWAL, use the same account_id
                related_account = account_id

            cur.execute(
                "INSERT INTO transactions (account_id, txn_type, amount, related_account_id, status) VALUES (%s, %s, %s, %s, 'COMPLETED')",
                (account_id, txn_type, amount, related_account),
            )
            transactions_created += 1

        print(f"✅ Generated {len(customer)} customers, {len(accounts)} accounts, {transactions_created} transactions.")
    except psycopg2.Error as e:
        print(f"❌ Database error: {e}")
        print(f"   Error details: {e.pgcode} - {e.pgerror}")
        raise
    except Exception as e:
        print(f"❌ Unexpected error: {e}")
        import traceback
        traceback.print_exc()
        raise

# -----------------------------
# Main loop
# -----------------------------
try:
    iteration = 0
    while True:
        iteration += 1
        print(f"\n--- Iteration {iteration} started ---")
        run_iteration()
        print(f"--- Iteration {iteration} finished ---")
        if not LOOP:
            break
        time.sleep(SLEEP_SECONDS)

except KeyboardInterrupt:
    print("\n⚠️  Interrupted by user. Exiting gracefully...")
except psycopg2.Error as e:
    print(f"\n❌ Database error in main loop: {e}")
    print(f"   Error details: {e.pgcode} - {e.pgerror}")
except Exception as e:
    print(f"\n❌ Unexpected error in main loop: {e}")
    import traceback
    traceback.print_exc()
finally:
    if 'cur' in locals():
        cur.close()
    if 'conn' in locals():
        conn.close()
    print("🔌 Database connection closed")
    sys.exit(0)