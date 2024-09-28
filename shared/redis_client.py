import redis.asyncio as redis

# Kết nối dùng chung, các service sẽ import từ đây
redis_client = redis.from_url("redis://localhost", decode_responses=True)

# Tên channel dùng chung để tránh lỗi gõ sai
ORDER_CHANNEL = "order_events"