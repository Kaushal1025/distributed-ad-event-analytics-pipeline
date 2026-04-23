from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum, when, round


INPUT_FILE = "data/ad_events.csv"
OUTPUT_DIR = "output/campaign_metrics"


def main():
    spark = SparkSession.builder \
        .appName("AdEventAnalyticsPipeline") \
        .master("local[*]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse") \
        .getOrCreate()

    events = spark.read.csv(INPUT_FILE, header=True, inferSchema=True)

    metrics = events.groupBy("campaign_id").agg(
        count("*").alias("total_events"),
        spark_sum(when(col("event_type") == "impression", 1).otherwise(0)).alias("impressions"),
        spark_sum(when(col("event_type") == "click", 1).otherwise(0)).alias("clicks")
    )

    metrics = metrics.withColumn(
        "ctr",
        round((col("clicks") / col("impressions")) * 100, 2)
    )

    metrics.orderBy(col("ctr").desc()).show(20)

    metrics.coalesce(1).write.mode("overwrite").csv(
        OUTPUT_DIR,
        header=True
    )

    spark.stop()


if __name__ == "__main__":
    main()