"""
Kafka -> Spark Structured Streaming -> Delta Lake + PostgreSQL

Late data     : withWatermark on event time.
Duplicates    : dropDuplicatesWithinWatermark(order_id) inside the stream.
Idempotency   : both sinks tolerate replays of a micro-batch (after a crash/restart):
                  - Delta:    transactional append, txnAppId + txnVersion=batch_id
                              (a replayed batch with the same version is skipped)
                  - Postgres: INSERT ... ON CONFLICT (order_id) DO NOTHING

NOTE: txnVersion is the micro-batch id, which is tied to the checkpoint. Never delete the
checkpoint folder and keep the Delta table (batch ids restart at 0 and writes would be skipped).
Reset both together (docker compose down -v).
"""
import os
import time

from pyspark.sql import SparkSession, functions as F, types as T

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders")
PG_URL = os.environ["PG_URL"]
PG_USER = os.environ["PG_USER"]
PG_PASS = os.environ["PG_PASS"]
DELTA_PATH = os.getenv("DELTA_PATH", "/data/delta/orders")
CHECKPOINT = os.getenv("CHECKPOINT_PATH", "/data/checkpoints/orders")
WATERMARK = os.getenv("WATERMARK", "10 minutes")
TRIGGER = os.getenv("TRIGGER_INTERVAL", "1 second")
MAX_OFFSETS = os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000")
STARTING = os.getenv("STARTING_OFFSETS", "earliest")

spark = (
    SparkSession.builder.appName("order-analytics-stream")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.databricks.delta.properties.defaults.checkpointInterval", "100")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("currency", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("event_ms", T.LongType()),
    T.StructField("produced_ms", T.LongType()),
])

PG_COLS = ["order_id", "customer_id", "product_id", "category", "quantity", "amount",
           "currency", "status", "event_ts", "produced_ts", "kafka_ts"]

reader = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", STARTING)
    .option("maxOffsetsPerTrigger", MAX_OFFSETS)
    .option("failOnDataLoss", "false")
)
# Optional: managed Kafka (Confluent Cloud / MSK / Event Hubs)
if os.getenv("KAFKA_SASL_JAAS"):
    reader = (reader.option("kafka.security.protocol", "SASL_SSL")
              .option("kafka.sasl.mechanism", os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"))
              .option("kafka.sasl.jaas.config", os.environ["KAFKA_SASL_JAAS"]))

raw = reader.load()

orders = (
    raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("o"),
               F.col("timestamp").alias("kafka_ts"))
    .select("o.*", "kafka_ts")
    .filter(F.col("order_id").isNotNull() & F.col("event_ms").isNotNull())
    .withColumn("event_ts", (F.col("event_ms") / 1000).cast("timestamp"))
    .withColumn("produced_ts", (F.col("produced_ms") / 1000).cast("timestamp"))
    .withColumn("event_date", F.to_date("event_ts"))
    .withWatermark("event_ts", WATERMARK)
    .dropDuplicatesWithinWatermark(["order_id"])
)


def run_sql(sql: str):
    """Execute a SQL statement on Postgres via the JVM. Spark's JDBC writer has already
    registered the Postgres driver with DriverManager in this batch, so no Class.forName."""
    jvm = spark._sc._gateway.jvm
    conn = jvm.java.sql.DriverManager.getConnection(PG_URL, PG_USER, PG_PASS)
    try:
        stmt = conn.createStatement()
        stmt.executeUpdate(sql)
        stmt.close()
    finally:
        conn.close()


def write_batch(df, batch_id: int):
    t0 = time.time()
    df = df.persist()
    n = df.count()
    t1 = time.time()
    if n == 0:
        df.unpersist()
        return

    # 1) Delta: plain append, idempotent per micro-batch (replayed batch_id is skipped)
    (df.coalesce(1).write.format("delta")
       .mode("append")
       .partitionBy("event_date")
       .option("txnAppId", "order-analytics-stream")
       .option("txnVersion", batch_id)
       .save(DELTA_PATH))
    t2 = time.time()

    # 2) PostgreSQL (stage, then ON CONFLICT DO NOTHING)
    (df.select(*PG_COLS).write.format("jdbc")
     .option("url", PG_URL).option("dbtable", "stg_orders")
     .option("user", PG_USER).option("password", PG_PASS)
     .option("driver", "org.postgresql.Driver")
     .option("batchsize", "10000").option("truncate", "true")
     .mode("overwrite").save())
    t3 = time.time()
    cols = ", ".join(PG_COLS)
    run_sql(f"INSERT INTO orders ({cols}) SELECT {cols} FROM stg_orders "
            f"ON CONFLICT (order_id) DO NOTHING")
    t4 = time.time()

    print(f"[batch {batch_id}] rows={n} count={t1-t0:.1f}s delta={t2-t1:.1f}s "
          f"stage={t3-t2:.1f}s upsert={t4-t3:.1f}s", flush=True)
    df.unpersist()


query = (
    orders.writeStream.foreachBatch(write_batch)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime=TRIGGER)
    .start()
)
print("Streaming started", flush=True)
query.awaitTermination()
