from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# 1. Khởi tạo Spark Session (Job này chỉ in ra console nên không cần cấu hình ES)
spark = SparkSession.builder \
    .appName("RealTimeIPAlerting") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Định nghĩa Schema đầy đủ (bao gồm ip_address và user_agent mới thêm)
log_schema = StructType([
    StructField("user_id", IntegerType(), True),
    StructField("endpoint", StringType(), True),
    StructField("action", StringType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("response_time_ms", IntegerType(), True),
    StructField("timestamp", StringType(), True),
    StructField("ip_address", StringType(), True),
    StructField("user_agent", StringType(), True)
])

print("⏳ [Alerting Job] Đang kết nối tới Kafka để canh gác IP...")

# 3. Đọc luồng dữ liệu từ Kafka (Dùng cổng 29092 giống file processor)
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

# 5. Xử lý logic Cảnh báo (Phát hiện IP tấn công)
# Lọc lỗi 500 và nhóm theo IP trong cửa sổ 10 giây
alert_logic_df = processed_df \
    .filter(col("status_code") == 500) \
    .withWatermark("timestamp", "10 seconds") \
    .groupBy(
        window(col("timestamp"), "10 seconds"),
        col("ip_address"),
        col("user_agent")
    ) \
    .agg(count("*").alias("attack_count")) \
    .filter(col("attack_count") > 20) # Ngưỡng: > 20 lỗi/10s từ 1 IP

# Làm đẹp bảng hiển thị
final_alert_df = alert_logic_df.select(
    col("window.start").alias("start_time"),
    col("ip_address"),
    col("attack_count"),
    col("user_agent")
)

# 6. Ghi cảnh báo ra màn hình Console
print("🚨 Đang truy quét các hành vi bất thường... Kết quả sẽ hiện bên dưới:")
query = final_alert_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()