import os,uuid
from contextlib import contextmanager
from pathlib import Path
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from .settings import DATA,flag
def session():
    os.environ.setdefault('SPARK_LOCAL_IP','127.0.0.1')
    builder=(SparkSession.builder.appName('FinTel V6').master(os.getenv('SPARK_MASTER','local[3]'))
        .config('spark.driver.memory',os.getenv('SPARK_DRIVER_MEMORY','3g'))
        .config('spark.sql.session.timeZone','UTC')
        .config('spark.sql.shuffle.partitions',os.getenv('SPARK_SHUFFLE_PARTITIONS','4'))
        .config('spark.databricks.delta.snapshotPartitions',os.getenv('DELTA_SNAPSHOT_PARTITIONS','2'))
        .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
        .config('spark.python.worker.reuse','true')
        .config('spark.sql.execution.arrow.pyspark.enabled','true')
        .config('spark.ui.enabled','false')
        .config('spark.ui.showConsoleProgress','false')
        .config('spark.sql.streaming.stopTimeout','30000')
        .config('spark.sql.streaming.noDataMicroBatches.enabled',os.getenv('V6_NO_DATA_MICROBATCHES','true'))
        .config('spark.ui.retainedJobs','50')
        .config('spark.ui.retainedStages','100')
        .config('spark.sql.ui.retainedExecutions','50')
        .config('spark.scheduler.mode','FAIR'))
    if flag('V6_DELTA_RS_NEWS') or flag('V6_DELTA_RS_STOCK') or flag('V6_DELTA_RS_BRONZE'):
        # The local delta-rs writer atomically replaces Delta metadata without
        # updating the sidecar CRC files created by Hadoop LocalFileSystem.
        builder.config('spark.hadoop.fs.file.impl','org.apache.hadoop.fs.RawLocalFileSystem')
    if flag('V6_SCHEDULER_POOLS'):
        builder.config('spark.scheduler.allocation.file',str(Path(__file__).with_name('scheduler.xml')))
    s=configure_spark_with_delta_pip(builder,extra_packages=['org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3']).getOrCreate()
    s.sparkContext.setLogLevel('WARN')
    return s


def append_arrow_transaction(table, rows, query_id, batch_id):
    """Append one Delta transaction for a single streaming checkpoint."""
    from deltalake import CommitProperties, Transaction, write_deltalake

    table.update_incremental()
    committed = table.transaction_version(query_id)
    if committed is not None and committed >= batch_id:
        return False
    write_deltalake(
        table, rows, mode='append',
        commit_properties=CommitProperties(app_transactions=[Transaction(query_id, batch_id)]),
    )
    return True
@contextmanager
def scheduler_pool(spark,name):
    if not flag('V6_SCHEDULER_POOLS'):
        yield
        return
    sc=spark.sparkContext
    key='spark.scheduler.pool'
    prior=sc.getLocalProperty(key)
    sc.setLocalProperty(key,name)
    try:
        yield
    finally:
        sc.setLocalProperty(key,prior)

def ensure(s,path,schema):
    if not (Path(path)/'_delta_log').exists():
        s.createDataFrame([],schema).write.format('delta').mode('errorifexists').save(str(path))
def lineage(name):
    p=DATA/'checkpoints'/name/'fintel-lineage'
    p.parent.mkdir(parents=True,exist_ok=True)
    if not p.exists(): p.write_text(uuid.uuid4().hex)
    return p.read_text().strip()
def delta_sink(df,name,path,trigger=None):
    return (df.writeStream.format('delta').queryName(name).outputMode('append')
        .option('checkpointLocation',str(DATA/'checkpoints'/name))
        .trigger(processingTime=trigger or os.getenv('TRIGGER_SECONDS','1')+' seconds').start(str(path)))
