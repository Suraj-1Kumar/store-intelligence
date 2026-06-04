FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
        libglib2.0-0 libgomp1 curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p data outputs

EXPOSE 8000

ENV PIPELINE__SIMULATION_MODE=true
ENV PIPELINE__SALES_DATA_PATH=/app/data/sales_data.csv
ENV STREAMING__REDIS_URL=redis://redis:6379/0
ENV DATABASE__DATABASE_URL=sqlite+aiosqlite:////app/data/store_intelligence.db
ENV API__HOST=0.0.0.0
ENV API__PORT=8000

CMD ["sh", "-c", "python main.py & uvicorn api.app:app --host 0.0.0.0 --port 8000 --workers 1"]