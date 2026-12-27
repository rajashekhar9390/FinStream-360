"""Execute the Databricks source locally, supplying only spark and display."""
from pathlib import Path
import os, json, runpy
from pyspark.sql import SparkSession
from importlib.metadata import version

root = Path(__file__).resolve().parent
builder = (SparkSession.builder.master("local[2]").appName("FinStream360")
           .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
           .config("spark.sql.shuffle.partitions","2")
           .config("spark.databricks.delta.snapshotPartitions","2")
           .config("spark.ui.enabled","false")
           .config("spark.ui.showConsoleProgress","false")
           .config("spark.sql.warehouse.dir",(root/"warehouse").as_uri()))
if os.getenv("DELTA_JARS"):
    builder = builder.config("spark.jars",os.environ["DELTA_JARS"])
else:
    from delta import configure_spark_with_delta_pip
    builder = configure_spark_with_delta_pip(builder)
spark=builder.getOrCreate()
try:
    print('Apache Spark',spark.version,'Delta Lake',version('delta-spark'),spark.sparkContext.master)
    state=runpy.run_path(str(root/'FinStream360_Free.py'),init_globals={'spark':spark,'display':lambda df:df.show(truncate=False)})
    def totals(table,key):
        return {r[0]:r[1] for r in spark.sql(f'SELECT {key},count(*) FROM {table} GROUP BY {key} ORDER BY {key}').collect()}
    report={'engine':'Apache Spark local[2]','spark':spark.version,'delta':version('delta-spark'),
            'schema':state['schema_name'],'status':totals('payments','status'),
            'reconciliation':totals('reconciliation','result'),
            'counts':{table:spark.table(table).count() for table in ['raw_payments','raw_late','rejects','payments','statement']},
            'merge_updates':[int(r[0]) for r in spark.sql("DESCRIBE HISTORY payments").where("operation='MERGE'").orderBy("version").selectExpr("operationMetrics['numTargetRowsUpdated']").collect()]}
    print(json.dumps(report,indent=2))
    assert report['merge_updates']==[132,0]
    assert report['status']=={'FAILED':588,'POSTED':9280,'REVERSED':132}
    assert sum(v for k,v in report['reconciliation'].items() if k!='matched')==29
    (root/'verified.json').write_text(json.dumps(report,indent=2))
    print('PASS: notebook assertions, reconciliation and Delta history')
finally:
    spark.stop()
