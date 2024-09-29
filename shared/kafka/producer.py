import json
import time
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from shared.config import settings


def create_producer() -> KafkaProducer | None:
    """Tạo một Kafka Producer với cơ chế thử lại."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=[settings.KAFKA_BOOTSTRAP_SERVERS],
            # Mã hóa tin nhắn dưới dạng JSON bytes
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            # Số lần thử lại nếu gửi thất bại
            retries=5,
        )
        print("✅ Kết nối đến Kafka thành công!")
        return producer
    except NoBrokersAvailable:
        print(
            f"❌ Không thể kết nối đến broker tại {settings.KAFKA_BOOTSTRAP_SERVERS}. Vui lòng kiểm tra lại Kafka server."
        )
        return None

