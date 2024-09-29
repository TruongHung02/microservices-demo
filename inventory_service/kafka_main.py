import asyncio
import json
from contextlib import asynccontextmanager
from fastapi import FastAPI
from aiokafka import AIOKafkaConsumer

# --- Kafka Settings ---
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
ORDER_TOPIC = "order_events"
CONSUMER_GROUP_ID = "inventory-group" # Group ID khác để nhận cùng message

async def kafka_consumer_handler():
    consumer = AIOKafkaConsumer(
        ORDER_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP_ID,
        auto_offset_reset='earliest'
    )
    await consumer.start()
    print(f"🏭 [Inventory Service] Đang lắng nghe trên topic '{ORDER_TOPIC}'...")
    try:
        async for message in consumer:
            order_data = json.loads(message.value.decode("utf-8"))
            print(f"🏭 [Inventory Service] Đã nhận sự kiện. Trừ '{order_data['quantity']}' sản phẩm '{order_data['product_id']}' khỏi kho.")
    finally:
        print("🛑 [Inventory Service] Dừng lắng nghe.")
        await consumer.stop()

@asynccontextmanager
async def lifespan(app: FastAPI):
    kafka_task = asyncio.create_task(kafka_consumer_handler())
    yield
    kafka_task.cancel()

app = FastAPI(title="Inventory Service", lifespan=lifespan)

@app.get("/health")
def health_check():
    return {"status": "ok"}