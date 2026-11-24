
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Kafka Consumer Test")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")
    .config("spark.python.worker.faulthandler.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read messages from Kafka
df = spark.read \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "matched-events") \
    .option("startingOffsets", "earliest") \
    .load()

# Define the schema of the original DataFrame
schema = StructType([
    StructField("kalshi_event_id", StringType()),
    StructField("kalshi_title", StringType()),
    StructField("polymarket_event_id", StringType()),
    StructField("polymarket_title", StringType()),
    StructField("cosine_similarity", DoubleType()),
    StructField("review_status", StringType())
])

# Convert JSON messages into DataFrame columns
matches_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Display the matched events
matches_df.show(truncate=False)

spark.stop()
