from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, sum as spark_sum, when, round
from pyspark.sql.types import StructType, StructField, StringType


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "ad-events"


schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("campaign_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("audience_segment", StringType(), True),
])


def main():
    spark = SparkSession.builder \
        .appName("RealTimeAdEventStreaming") \
        .master("local[*]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1"
        ) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    raw_events = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    parsed_events = raw_events.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    campaign_metrics = parsed_events.groupBy("campaign_id").agg(
        count("*").alias("total_events"),
        spark_sum(when(col("event_type") == "impression", 1).otherwise(0)).alias("impressions"),
        spark_sum(when(col("event_type") == "click", 1).otherwise(0)).alias("clicks"),
        spark_sum(when(col("event_type") == "conversion", 1).otherwise(0)).alias("conversions")
    ).withColumn(
        "ctr",
        when(col("impressions") > 0, round((col("clicks") / col("impressions")) * 100, 2)).otherwise(0)
    ).withColumn(
        "cvr",
        when(col("clicks") > 0, round((col("conversions") / col("clicks")) * 100, 2)).otherwise(0)
    )

    query = campaign_metrics.writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()