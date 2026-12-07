how to create a virtual env inside project folder.
1. python3 -m venv venv
2. source venv/bin/activate
3. pip install -r requirements.txt


pip freeze > requirements.txt
This command saves all currently installed Python packages and their exact versions into requirements.txt.

Make a requirements.txt with: fastapi, uvicorn, sqlalchemy (with the asyncio extra), asyncpg, alembic, redis, pydantic, pytest, pytest-asyncio, httpx, ruff.

Write docker-compose.yml with two services for now: postgres (version 16) and redis (version 7).