import asyncio
import json
from contextlib import asynccontextmanager
from fastapi import FastAPI
from aiokafka import AIOKafkaConsumer

# --- Kafka Settings ---
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
ORDER_TOPIC = "order_events"
CONSUMER_GROUP_ID = "notification-group" # Mỗi consumer group sẽ nhận 1 bản sao của message

async def kafka_consumer_handler():
    """
    Chạy nền, lắng nghe sự kiện từ Kafka topic để "gửi email".
    """
    consumer = AIOKafkaConsumer(
        ORDER_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP_ID,
        auto_offset_reset='earliest' # Bắt đầu đọc từ message cũ nhất nếu là consumer mới
    )
    
    # Bắt đầu kết nối consumer
    await consumer.start()
    print(f"📧 [Notification Service] Đang lắng nghe trên topic '{ORDER_TOPIC}'...")

    try:
        # Vòng lặp bất đồng bộ để nhận message
        async for message in consumer:
            try:
                # message.value là dạng bytes, cần decode
                order_data = json.loads(message.value.decode("utf-8"))
                
                # Mô phỏng việc gửi email
                print(f"📧 [Notification Service] Đã nhận sự kiện. Gửi email xác nhận đến '{order_data['user_email']}'.")
                
                # (Tùy chọn) Commit offset thủ công nếu enable_auto_commit=False
                # await consumer.commit()
            except json.JSONDecodeError:
                print(f"⚠️  [Notification Service] Không thể decode message: {message.value}")

    finally:
        # Dọn dẹp khi task bị hủy
        print("🛑 [Notification Service] Dừng lắng nghe.")
        await consumer.stop()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Tạo một background task để chạy consumer
    kafka_task = asyncio.create_task(kafka_consumer_handler())
    yield
    # Hủy task khi ứng dụng tắt
    kafka_task.cancel()

app = FastAPI(title="Notification Service", lifespan=lifespan)

@app.get("/health")
def health_check():
    return {"status": "ok"}