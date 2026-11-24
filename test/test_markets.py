from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Kafka Market Consumer Test")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")
    .config("spark.python.worker.faulthandler.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read market matches from Kafka
df = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "matched-markets")
    .option("startingOffsets", "earliest")
    .load()
)

# Define schema of the published market matches
schema = StructType([
    StructField("kalshi_event_id", StringType()),
    StructField("kalshi_contract_id", StringType()),
    StructField("kalshi_title", StringType()),
    StructField("kalshi_yes_label", StringType()),
    StructField("kalshi_no_token_id", StringType()),
    StructField("polymarket_event_id", StringType()),
    StructField("polymarket_contract_id", StringType()),
    StructField("polymarket_title", StringType()),
    StructField("polymarket_yes_label", StringType()),
    StructField("polymarket_no_token_id", StringType()),
    StructField("cosine_similarity", DoubleType()),
    StructField("rank", IntegerType())
])

# Convert Kafka JSON messages into DataFrame columns
matches_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Display the received market matches
print("Market matches received from Kafka:")

matches_df.select(
    "kalshi_title",
    "kalshi_yes_label",
    "polymarket_title",
    "polymarket_yes_label",
    "cosine_similarity",
    "kalshi_contract_id",
    "polymarket_contract_id"
).orderBy(
    "cosine_similarity", ascending=False
).show(100, truncate=False)

# Display total number of received matches
print("Total market matches:", matches_df.count())

spark.stop()