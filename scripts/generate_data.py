import uuid
import random
from faker import Faker
import pandas as pd
from datetime import datetime, timedelta

fake = Faker()

records = []

for _ in range(1000):
    transaction_id = str(uuid.uuid4())

    # Inject duplicates
    if random.random() < 0.05:
        transaction_id = records[-1]['transaction_id']

    amount = round(random.uniform(-50, 500), 2)

    record = {
        "transaction_id": transaction_id,
        "customer_id": f"C{random.randint(10000, 99999)}",
        "amount": amount,
        "timestamp": fake.date_time_between(
            start_date='-30d',
            end_date='now'
        ).isoformat() + "Z",
        "merchant": f"STORE_{random.randint(1,50)}"
    }

    records.append(record)

df = pd.DataFrame(records)
df.to_csv("/opt/airflow/scripts/customer_transactions.csv", index=False)

print("Data Generated")
