import asyncio
import json
from contextlib import asynccontextmanager
from fastapi import FastAPI
from shared.redis_client import redis_client, ORDER_CHANNEL

async def inventory_subscriber():
    """
    Chạy nền, lắng nghe sự kiện `order_created` để trừ kho.
    """
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(ORDER_CHANNEL)
    print(f"🏭 [Inventory Service] Đang lắng nghe trên kênh '{ORDER_CHANNEL}'...")

    while True:
        message = await pubsub.get_message(ignore_subscribe_messages=True)
        if message:
            order_data = json.loads(message['data'])
            # Mô phỏng việc trừ kho
            print(f"🏭 [Inventory Service] Đã nhận sự kiện. Trừ '{order_data['quantity']}' sản phẩm '{order_data['product_id']}' khỏi kho.")
        await asyncio.sleep(0.01)

@asynccontextmanager
async def lifespan(app: FastAPI):
    subscriber_task = asyncio.create_task(inventory_subscriber())
    yield
    subscriber_task.cancel()

app = FastAPI(title="Inventory Service", lifespan=lifespan)

@app.get("/health")
def health_check():
    return {"status": "ok"}