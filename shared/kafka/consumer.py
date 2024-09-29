import json
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from shared.config import settings


def create_consumer(topic: str = settings.KAFKA_TOPIC) -> KafkaConsumer | None:
    """Tạo một Kafka Consumer để đọc tin nhắn."""
    try:
        consumer = KafkaConsumer(
            # Tên topic để lắng nghe
            topic,
            # Địa chỉ của Kafka broker
            bootstrap_servers=[settings.KAFKA_BOOTSTRAP_SERVERS],
            # Bắt đầu đọc từ tin nhắn cũ nhất nếu là consumer mới
            auto_offset_reset="earliest",
            # Định danh cho consumer group
            group_id=settings.KAFKA_CONSUMER_GROUP,
            # Tự động giải mã tin nhắn từ bytes về dictionary
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        print("✅ Kết nối đến Kafka và lắng nghe topic thành công!")
        return consumer
    except NoBrokersAvailable:
        print(
            f"❌ Không thể kết nối đến broker tại {settings.KAFKA_BOOTSTRAP_SERVERS}. Vui lòng kiểm tra lại Kafka server."
        )
        return None
