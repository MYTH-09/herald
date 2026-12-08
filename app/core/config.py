import os

from dotenv import load_dotenv

load_dotenv()

# Database configuration
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+asyncpg://myapp_user:myapp_password@localhost:5432/myapp_db",
)

# Redis configuration
REDIS_URL = os.getenv(
    "REDIS_URL",
    "redis://localhost:6379/0",
)

# Redis Streams configuration
STREAM_NAME = "herald:notifications"
CONSUMER_GROUP = "herald:workers"
# Provider delivery tracking
SUCCESSFUL_SENDS_HASH = "herald:provider:successful_sends"
