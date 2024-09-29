import json
from contextlib import asynccontextmanager
from fastapi import FastAPI
from aiokafka import AIOKafkaProducer
from shared.schemas import Order

# --- Kafka Settings ---
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
ORDER_TOPIC = "order_events"

# --- Global Kafka Producer ---
# Quản lý producer như một biến global để tái sử dụng kết nối
kafka_producer: AIOKafkaProducer | None = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global kafka_producer
    # Khởi tạo và kết nối producer khi ứng dụng bắt đầu
    kafka_producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    await kafka_producer.start()
    print("🚀 [Order Service] Kafka producer đã kết nối.")
    yield
    # Dọn dẹp và đóng kết nối khi ứng dụng kết thúc
    await kafka_producer.stop()
    print("👋 [Order Service] Kafka producer đã đóng.")

app = FastAPI(title="Order Service", lifespan=lifespan)

@app.post("/orders", status_code=202)
async def create_order(order: Order):
    """
    Nhận đơn hàng và publish sự kiện tới Kafka.
    """
    print(f"📦 [Order Service] Đã nhận đơn hàng: {order.model_dump()}")
    
    # Chuyển đổi dữ liệu thành JSON string, sau đó encode thành bytes
    event_data_bytes = order.model_dump_json().encode("utf-8")

    # Gửi message tới Kafka topic
    await kafka_producer.send_and_wait(ORDER_TOPIC, event_data_bytes)
    
    print(f"✔️  [Order Service] Đã publish sự kiện lên topic '{ORDER_TOPIC}'")
    
    return {"message": "Yêu cầu đặt hàng đã được tiếp nhận."}