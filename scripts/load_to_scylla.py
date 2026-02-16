from cassandra.cluster import Cluster
import pandas as pd

cluster = Cluster(["scylla"])
session = cluster.connect("customer_keyspace")

df = pd.read_parquet("/opt/airflow/delta-lake/daily_totals_output")

for _, row in df.iterrows():
    session.execute("""
        INSERT INTO daily_customer_totals
        (customer_id, transaction_date, daily_total)
        VALUES (%s, %s, %s)
    """, (
        row["customer_id"],
        row["transaction_date"],
        float(row["daily_total"])
    ))

print("Data Loaded Successfully")
