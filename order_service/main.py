from fastapi import FastAPI
from shared.redis_client import redis_client, ORDER_CHANNEL
from shared.schemas import Order

app = FastAPI(title="Order Service")

@app.post("/orders", status_code=202)
async def create_order(order: Order):
    """
    Nhận đơn hàng và publish sự kiện `order_created`.
    """
    print(f"📦 [Order Service] Đã nhận đơn hàng: {order.model_dump()}")

    # Chuyển đổi dữ liệu thành JSON string
    event_data = order.model_dump_json()

    # Publish sự kiện lên Redis channel
    await redis_client.publish(ORDER_CHANNEL, event_data)
    print(f"✔️  [Order Service] Đã publish sự kiện lên kênh '{ORDER_CHANNEL}'")

    return {"message": "Yêu cầu đặt hàng đã được tiếp nhận."}