from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, avg, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# 1. Khởi tạo Spark Session (Đổi localhost thành elasticsearch)
spark = SparkSession.builder \
    .appName("RealTimeLogAnalytics") \
    .config("spark.es.nodes", "elasticsearch") \
    .config("spark.es.port", "9200") \
    .config("spark.es.nodes.wan.only", "true") \
    .config("spark.es.index.auto.create", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Định nghĩa Schema khớp với dữ liệu từ FastAPI Producer
log_schema = StructType([
    StructField("user_id", IntegerType(), True),
    StructField("endpoint", StringType(), True),
    StructField("action", StringType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("response_time_ms", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

print("⏳ Đang kết nối tới Kafka...")

# 3. Đọc luồng dữ liệu từ Kafka Topic (Đổi cổng thành kafka:29092)
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "web-logs-topic") \
    .option("startingOffsets", "latest") \
    .load()

# 4. Tiền xử lý: Parse JSON và ép kiểu thời gian
parsed_df = kafka_df.select(
    from_json(col("value").cast("string"), log_schema).alias("data")
).select("data.*")

processed_df = parsed_df.withColumn("timestamp", to_timestamp(col("timestamp")))

# 5. Xử lý logic (Aggregation)
aggregated_df = processed_df \
    .withWatermark("timestamp", "10 seconds") \
    .groupBy(
        window(col("timestamp"), "10 seconds"),
        col("endpoint"),
        col("status_code")
    ) \
    .agg(
        count("*").alias("total_requests"),
        avg("response_time_ms").alias("avg_response_time")
    )

final_df = aggregated_df.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("endpoint"),
    col("status_code"),
    col("total_requests"),
    col("avg_response_time")
)

# 6. Ghi kết quả liên tục vào Elasticsearch
print("🚀 Đang đẩy luồng dữ liệu sang Elasticsearch...")
query = final_df.writeStream \
    .format("es") \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/spark-checkpoints") \
    .start("processed-logs-index")

query.awaitTermination()