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
# Outbox configuration
OUTBOX_BATCH_SIZE = 100
OUTBOX_POLL_INTERVAL = 0.2
OUTBOX_ERROR_INTERVAL = 1.0

# Provider configuration
PROVIDER_CONFIG_PREFIX = "herald:provider"
PROVIDER_TIMEOUT_SECONDS = 3.0

# Delay Queue configuration
BASE_SECONDS = 1.0
CAP_SECONDS = 30.0
MAX_ATTEMPTS = 5
DELAYED_KEY = "herald:delayed"

# Scheduler configuration
SCHEDULER_POLL_INTERVAL = 0.2
SCHEDULER_ERROR_INTERVAL = 1.0
SCHEDULER_BATCH_SIZE = 100

# XGroup consumer configuration
VISIBILITY_TIMEOUT_MS = int(os.getenv("VISIBILITY_TIMEOUT_MS", "10000"))

REAPER_POLL_INTERVAL = 2.0
REAPER_BATCH_SIZE = 1
