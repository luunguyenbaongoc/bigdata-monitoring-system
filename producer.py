from fastapi import FastAPI, BackgroundTasks
from pydantic import BaseModel
from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

app = FastAPI(title="Log Ingestion API", description="API nhận và đẩy log vào Kafka")

# Khởi tạo Kafka Producer kết nối tới cổng 9092 của container Kafka
try:
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    print("✅ Đã kết nối thành công tới Kafka!")
except Exception as e:
    print(f"❌ Lỗi kết nối Kafka: {e}")

TOPIC_NAME = 'web-logs-topic'

# Schema cho 1 dòng log chuẩn
class LogEvent(BaseModel):
    user_id: int
    endpoint: str
    action: str
    status_code: int
    response_time_ms: int
    timestamp: str = None

# Dữ liệu giả lập để sinh log tự động
ENDPOINTS = ["/home", "/api/news/latest", "/api/ocr/extract", "/admin/dashboard", "/login"]
ACTIONS = ["view", "click", "upload_image", "read_article", "login_attempt"]
STATUS_CODES = [200, 200, 200, 200, 201, 400, 401, 404, 500] # Tỉ lệ 200 nhiều hơn để mô phỏng bình thường
MOCK_IPS = ["192.168.1.10", "10.0.0.5", "172.16.0.100", "45.33.22.11", "210.10.55.2"]
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/121.0.0.0",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) Safari/605.1.15",
    "python-requests/2.31.0" # Giả lập bot tấn công bằng script python
]

# 1. API nhận log đơn lẻ (Từ Frontend gọi về)
@app.post("/track")
async def track_event(event: LogEvent):
    if not event.timestamp:
        event.timestamp = datetime.utcnow().isoformat()
    
    # Đẩy dữ liệu vào Kafka
    producer.send(TOPIC_NAME, event.dict())
    producer.flush() # Đảm bảo dữ liệu được gửi đi ngay
    
    return {"status": "success", "message": "Log đã được đẩy vào Kafka"}

# Hàm chạy ngầm để sinh log liên tục
def generate_mock_logs(num_events: int, is_attack: bool = False):
    for _ in range(num_events):
        event = {
            "user_id": random.randint(1, 1000),
            "endpoint": random.choice(ENDPOINTS),
            "action": random.choice(ACTIONS),
            "status_code": 500 if is_attack else random.choice(STATUS_CODES),
            "response_time_ms": random.randint(1000, 5000) if is_attack else random.randint(10, 300),
            "timestamp": datetime.utcnow().isoformat(),
            # --- CÁC TRƯỜNG MỚI THÊM ---
            "ip_address": random.choice(MOCK_IPS),
            "user_agent": random.choice(USER_AGENTS)
        }
        
        producer.send(TOPIC_NAME, event)
        
        # Nghỉ một chút giữa các log để giống real-time (bỏ qua nếu đang mô phỏng tấn công)
        if not is_attack:
            time.sleep(random.uniform(0.1, 0.5))
            
    producer.flush()

# 2. API kích hoạt sinh log tự động (Dùng cho Demo)
@app.post("/simulate")
async def simulate_traffic(background_tasks: BackgroundTasks, count: int = 100, attack: bool = False):
    """
    Kích hoạt background task để bắn data.
    - count: Số lượng log muốn sinh ra.
    - attack: Nếu True, sẽ bắn toàn bộ lỗi 500 với tốc độ cao để test hệ thống cảnh báo.
    """
    background_tasks.add_task(generate_mock_logs, count, attack)
    mode = "TẤN CÔNG (Lỗi 500)" if attack else "BÌNH THƯỜNG"
    return {"status": "processing", "message": f"Đang sinh {count} logs ở chế độ {mode}..."}