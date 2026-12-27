# Databricks notebook source
"""Use a dedicated Unity Catalog schema and volume in a development workspace."""
import re
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

for key, default in [('catalog','main'),('schema','finstream'),('source','files'),
                     ('namespace',''),('hub','payments'),('mode','batch')]:
    dbutils.widgets.text(key, default)
catalog, schema, source, namespace, hub, mode = [
    dbutils.widgets.get(k) for k in ['catalog','schema','source','namespace','hub','mode']]
assert all(re.fullmatch('[a-zA-Z_][a-zA-Z_0-9]*',x) for x in (catalog,schema))
assert source in ('files','events') and mode in ('batch','live')
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")
root = f"/Volumes/{catalog}/{schema}/landing"
checkpoint = f"{root}/checkpoints/{source}"
ddl = "txn BIGINT, customer BIGINT, day STRING, channel STRING, paise BIGINT, status STRING, version BIGINT"

history = spark.read.schema("customer LONG,since DATE,branch INT,segment STRING").option("header",True).csv(root+"/customers.csv")
history.withColumn("until_day",F.lead("since").over(Window.partitionBy("customer").orderBy("since"))).write.mode("overwrite").saveAsTable("customers")
statement = spark.read.schema("txn LONG,settled LONG").option("header",True).csv(root+"/statement.csv")
if statement.filter("txn IS NULL OR settled IS NULL").take(1) or statement.groupBy("txn").count().filter("count>1").take(1):
    raise ValueError("Statement must have one non-null amount per key")
statement.write.mode("overwrite").saveAsTable("statement")
spark.sql(f"CREATE TABLE IF NOT EXISTS payments ({ddl}) USING DELTA")

if source == 'files':
    events = (spark.readStream.format('cloudFiles').option('cloudFiles.format','text')
              .load(root+'/incoming').selectExpr('value AS payload'))
else:
    assert re.fullmatch('[a-zA-Z0-9-]+',namespace)
    secret = dbutils.secrets.get(scope='finstream',key='listen')
    auth = ('kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
            'username="$ConnectionString" password="'+secret+'";')
    events = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers",namespace+".servicebus.windows.net:9093")
              .option("subscribe",hub).option("startingOffsets","earliest")
              .option("kafka.security.protocol","SASL_SSL").option("kafka.sasl.mechanism","PLAIN")
              .option("kafka.sasl.jaas.config",auth).load().selectExpr("cast(value as string) AS payload"))

def apply_batch(batch, epoch):
    # Transaction identifiers keep a retried microbatch out of the audit tables.
    def append(df, name):
        (df.write.format('delta').mode('append').option('txnAppId','fs360-'+source+'-'+name)
         .option('txnVersion',epoch).saveAsTable(name))
    append(batch,'bronze')
    known = spark.table('customers').groupBy('customer').agg(F.min('since').alias('first_day'))
    parsed = batch.select('payload',F.from_json('payload',ddl).alias('e')).select('payload','e.*').join(known,'customer','left')
    valid = F.coalesce(F.expr("""txn>0 AND customer>0 AND version>0 AND paise BETWEEN 1 AND 10000000000
         AND channel IN ('UPI','ATM','CARD','LOAN') AND status IN ('POSTED','FAILED','REVERSED')
         AND try_cast(day AS DATE)>=first_day AND cast(try_cast(day AS DATE) AS STRING)=day"""),F.lit(False))
    append(parsed.filter(~valid).select('payload'),'rejects')
    latest = (parsed.filter(valid).drop('first_day','payload')
              .withColumn('rn',F.row_number().over(Window.partitionBy('txn').orderBy(F.desc('version'))))
              .filter('rn=1').drop('rn'))
    (DeltaTable.forName(spark,'payments').alias('p').merge(latest.alias('s'),'p.txn=s.txn')
     .whenMatchedUpdateAll(condition='s.version>p.version').whenNotMatchedInsertAll().execute())

spark.sql("""CREATE OR REPLACE VIEW recon AS
 SELECT coalesce(p.txn,s.txn) txn,day,channel,paise,settled,
 CASE WHEN p.txn IS NULL THEN 'unexpected' WHEN s.txn IS NULL THEN 'missing'
 WHEN paise<>settled THEN 'different' ELSE 'matched' END result
 FROM (SELECT * FROM payments WHERE status='POSTED') p FULL OUTER JOIN statement s ON p.txn=s.txn""")
spark.sql("""CREATE OR REPLACE VIEW branch_volume AS SELECT branch,segment,count(*) volume,sum(paise) paise
 FROM payments p JOIN customers c ON p.customer=c.customer AND cast(p.day AS DATE)>=since
 AND (until_day IS NULL OR cast(p.day AS DATE)<until_day) WHERE status='POSTED' GROUP BY branch,segment""")
writer = events.writeStream.option('checkpointLocation',checkpoint).foreachBatch(apply_batch)
query = (writer.trigger(availableNow=True) if mode=='batch' else writer.trigger(processingTime='15 seconds')).start()
query.awaitTermination()
