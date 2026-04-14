FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    fastapi==0.109.0 \
    uvicorn[standard]==0.27.0 \
    sqlalchemy==2.0.25 \
    psycopg2-binary==2.9.9 \
    kafka-python==2.0.2 \
    redis==5.0.1 \
    pydantic==2.5.3

COPY . /app

CMD ["python", "app/main.py"]
