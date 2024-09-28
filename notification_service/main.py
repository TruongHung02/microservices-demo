import asyncio
import json
from contextlib import asynccontextmanager
from fastapi import FastAPI
from shared.redis_client import redis_client, ORDER_CHANNEL

async def notification_subscriber():
    """
    Chạy nền, lắng nghe sự kiện `order_created` để gửi email.
    """
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(ORDER_CHANNEL)
    print(f"📧 [Notification Service] Đang lắng nghe trên kênh '{ORDER_CHANNEL}'...")

    while True:
        message = await pubsub.get_message(ignore_subscribe_messages=True)
        if message:
            order_data = json.loads(message['data'])
            # Mô phỏng việc gửi email
            print(f"📧 [Notification Service] Đã nhận sự kiện. Gửi email xác nhận đến '{order_data['user_email']}'.")
        await asyncio.sleep(0.01)

@asynccontextmanager
async def lifespan(app: FastAPI):
    subscriber_task = asyncio.create_task(notification_subscriber())
    yield
    subscriber_task.cancel()

app = FastAPI(title="Notification Service", lifespan=lifespan)

@app.get("/health")
def health_check():
    return {"status": "ok"}