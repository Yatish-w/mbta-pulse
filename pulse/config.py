"""Settings from environment variables (see .env.example)."""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC_VEHICLES = os.getenv("TOPIC_VEHICLES", "vehicles")
TOPIC_PARTITIONS = int(os.getenv("TOPIC_PARTITIONS", "3"))

PG_DSN = os.getenv("PG_DSN", "postgresql://pulse:pulse@localhost:5432/pulse")

MBTA_API_KEY = os.getenv("MBTA_API_KEY") or None
POLL_SECONDS = float(os.getenv("POLL_SECONDS", "10"))

CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "pg-writer")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))
