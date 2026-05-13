import os

# Ép buộc hệ thống sử dụng đúng Java 17 (Thay đổi đường dẫn nếu máy bạn lưu ở chỗ khác)
os.environ["JAVA_HOME"] = "C:\\Program Files\\Java\\jdk-17"

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, count, window
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, LongType

# Khởi tạo Spark Session và tự động tải thư viện Kafka bản 4.1.1 (Scala 2.13)
spark = SparkSession.builder \
    .appName("MovieRatingProcessor") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1") \
    .getOrCreate()

# Giảm bớt log rác của Spark, chỉ hiện thông báo lỗi và kết quả
spark.sparkContext.setLogLevel("WARN")

# Định nghĩa Schema để đọc dữ liệu từ luồng mô phỏng
schema = StructType([
    StructField("userId", IntegerType(), True),
    StructField("movieId", IntegerType(), True),
    StructField("rating", FloatType(), True),
    StructField("timestamp", LongType(), True)
])

# Đọc streaming từ Kafka Topic "movie_ratings"
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "movie_ratings") \
    .option("startingOffsets", "latest") \
    .load()

# Parse chuỗi JSON nhận được từ Kafka thành các cột dữ liệu
parsed_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp", col("timestamp").cast("timestamp"))

# Xử lý Stream: Tính rating trung bình và tổng số lượt đánh giá
# Sử dụng cơ chế Window 1 phút, trượt mỗi 30 giây để cập nhật liên tục
agg_df = parsed_df \
    .withWatermark("timestamp", "1 minutes") \
    .groupBy(
        window(col("timestamp"), "1 minutes", "30 seconds"),
        col("movieId")
    ) \
    .agg(
        avg("rating").alias("avg_rating"),
        count("rating").alias("total_ratings")
    )

# Xuất kết quả tính toán ra màn hình Console
query = agg_df.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()