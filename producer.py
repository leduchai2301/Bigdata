import pandas as pd
from kafka import KafkaProducer
import json
import time

# Cấu hình Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
TOPIC_NAME = 'movie_ratings'


def simulate_streaming(file_path):
    print("Bắt đầu mô phỏng streaming dữ liệu...")
    # Đọc chunk để không load toàn bộ vào RAM
    chunksize = 50
    for chunk in pd.read_csv(file_path, chunksize=chunksize):
        for index, row in chunk.iterrows():
            data = {
                'userId': int(row['userId']),
                'movieId': int(row['movieId']),
                'rating': float(row['rating']),
                'timestamp': int(time.time())  # Tạo timestamp mới để mô phỏng realtime
            }
            producer.send(TOPIC_NAME, value=data)

        print(f"Đã gửi {chunksize} bản ghi...")
        time.sleep(2)  # Delay 2 giây giữa các chunk để mô phỏng luồng dữ liệu liên tục


if __name__ == "__main__":
    # Thay đường dẫn tới file ratings.csv của bạn
    simulate_streaming('C:\\Users\\ratings.csv')