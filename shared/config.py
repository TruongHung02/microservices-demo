import os
from dotenv import load_dotenv

# Load .env một lần
load_dotenv()

class Settings:
    # Kafka server
    KAFKA_BOOTSTRAP_SERVERS=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    # Kafka topic
    KAFKA_TOPIC=os.getenv("KAFKA_TOPIC", "invoices")
    # Kafka consumer group
    KAFKA_CONSUMER_GROUP=os.getenv("KAFKA_CONSUMER_GROUP", "invoice-processing-group")
    # Redis URL
    REDIS_URL=os.getenv("REDIS_URL", "redis://localhost")

# Tạo instance để dùng chung
settings = Settings()
