# Databricks notebook source
# MAGIC %md
# MAGIC # FinStream 360 | Settlement exceptions
# MAGIC Reproduce the Azure smoke-test fixture separately on Free Edition using synthetic records.
# MAGIC Each execution uses an isolated schema. No Azure credentials or external storage connections.

# COMMAND ----------
"""Reproducible bank switch and independent end-of-day statement fixtures."""
import argparse
import csv
import json
import random
from pathlib import Path

CHANNELS = ("UPI", "CARD", "ATM", "LOAN")
FIELDS = "txn customer day channel paise status version".split()


def generate(root, n, customers):
    if min(n, customers) < 1:
        raise ValueError("positive sizes required")
    root.mkdir(parents=True, exist_ok=False)
    rng = random.Random(360)
    with (root / "customers.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["customer", "since", "branch", "segment"])
        for c in range(1, customers + 1):
            w.writerow([c, "2026-01-01", c % 20, "STANDARD"])
            if c % 5 == 0:
                w.writerow([c, "2026-01-16", (c+1) % 20, "PLUS"])
    with (root/"payments.jsonl").open("w") as raw, (root/"statement.csv").open("w", newline="") as bank, (root/"late.jsonl").open("w") as late:
        w = csv.writer(bank)
        w.writerow(["txn", "settled"])
        for i in range(1, n+1):
            amount = rng.randint(100, 12000000)
            status = "FAILED" if i % 17 == 0 else "POSTED"
            event = dict(zip(FIELDS, [i, rng.randint(1, customers),
                          f"2026-01-{rng.randint(1,31):02}", rng.choice(CHANNELS), amount, status, 1]))
            raw.write(json.dumps(event)+"\n")
            if i % 100 == 0:
                raw.write(json.dumps(event)+"\n")
            if i % 250 == 0:
                raw.write(json.dumps(dict(event, txn=-i, paise=-1))+"\n")
            if status == "FAILED":
                continue
            if i % 71 == 0:
                late.write(json.dumps(dict(event, version=2, status="REVERSED"))+"\n")
                continue
            if i % 997:
                w.writerow([i, amount + (100 if i % 503 == 0 else 0)])
        w.writerow([n+1, 35000])


import tempfile
from uuid import uuid4
from pyspark.sql import functions as F, Window
from pyspark.sql.types import StructType

schema_name = 'finstream360_' + uuid4().hex[:10]
spark.sql(f'CREATE SCHEMA {schema_name}')
spark.sql(f'USE SCHEMA {schema_name}')
print('Working schema',schema_name)
with tempfile.TemporaryDirectory() as folder:
    root=Path(folder)/'input'
    generate(root,10000,500)
    for file in ['payments','late']:
        events=[json.loads(line) for line in (root/(file+'.jsonl')).read_text().splitlines()]
        spark.createDataFrame(events).write.format('delta').saveAsTable('raw_'+file)
    with (root/'statement.csv').open() as f:
        rows=[(int(r['txn']),int(r['settled'])) for r in csv.DictReader(f)]
        spark.createDataFrame(rows,['txn','settled']).write.format('delta').saveAsTable('statement')
    with (root/'customers.csv').open() as f:
        dim=[(int(r['customer']),r['since'],int(r['branch']),r['segment']) for r in csv.DictReader(f)]
        spark.createDataFrame(dim,['customer','since','branch','segment']).write.format('delta').saveAsTable('customer_history')
# COMMAND ----------
spark.sql("""CREATE OR REPLACE VIEW dim_customer AS SELECT *,
 lead(since,1,'9999-12-31') OVER(PARTITION BY customer ORDER BY since) AS until_day
 FROM customer_history""")
spark.sql("CREATE OR REPLACE TABLE rejects USING DELTA AS SELECT * FROM raw_payments WHERE txn<=0 OR paise<=0")
spark.sql("""CREATE OR REPLACE TABLE payments USING DELTA AS
 SELECT DISTINCT * FROM raw_payments WHERE txn>0 AND paise>0""")
spark.sql("""CREATE OR REPLACE VIEW reconciliation AS
 SELECT coalesce(p.txn,s.txn) AS txn,p.channel,p.paise,s.settled,
 CASE WHEN p.txn IS NULL THEN 'unexpected' WHEN s.txn IS NULL THEN 'missing'
 WHEN p.paise<>s.settled THEN 'different' ELSE 'matched' END AS result
 FROM (SELECT * FROM payments WHERE status='POSTED') p FULL JOIN statement s ON p.txn=s.txn""")
def exceptions():
    return spark.table('reconciliation').where("result <> 'matched'").count()
assert spark.table('rejects').count()==40 and spark.table('payments').count()==10000
assert exceptions()==161
# COMMAND ----------
for attempt in (1,2):
    spark.sql("""MERGE INTO payments p USING raw_late l ON p.txn=l.txn
    WHEN MATCHED AND l.version>p.version THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *""").collect()
    assert exceptions()==29
    print('Merge',attempt,'verified. Remaining exceptions',29)
spark.sql("""CREATE OR REPLACE VIEW branch_totals AS SELECT branch, segment,
 count(*) AS volume,sum(paise) AS total_paise FROM payments p JOIN dim_customer c
 ON p.customer=c.customer AND p.day>=c.since AND p.day<c.until_day
 WHERE p.status='POSTED' GROUP BY branch,segment""")
assert spark.sql('SELECT sum(volume) FROM branch_totals').first()[0]==9280
display(spark.sql('SELECT result,count(*) AS items FROM reconciliation GROUP BY result ORDER BY items DESC'))
