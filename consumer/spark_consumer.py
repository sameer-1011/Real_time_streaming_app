from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, when, lit
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

spark = SparkSession.builder \
    .appName("KafkaOrdersConsumer") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
schema = StructType([
    StructField("order_id", IntegerType()),
    StructField("product", StringType()),
    StructField("amount", IntegerType())
])

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "orders") \
    .load()
orders = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

orders = orders.withColumn(
    "processed_time",
    current_timestamp()
)

orders = orders.withColumn(
    "category",
    when(col("amount") > 30000, "High Value")
    .otherwise("Normal")
)

orders = orders.withColumn(
    "payment_mode",
    lit("UPI")
)

orders = orders.filter(
    (col("amount") > 0) &
    (col("product").isNotNull())
)


query = orders.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

query.awaitTermination()