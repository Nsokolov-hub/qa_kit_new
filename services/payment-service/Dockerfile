FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    fastapi==0.109.0 \
    uvicorn[standard]==0.27.0 \
    sqlalchemy==2.0.25 \
    psycopg2-binary==2.9.9 \
    kafka-python==2.0.2 \
    redis==5.0.1 \
    pydantic==2.5.3 \
    httpx==0.26.0 \
    stripe==7.10.0 \
    slowapi==0.1.9 \
    prometheus-fastapi-instrumentator==6.1.0

COPY . /app

EXPOSE 8004

CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8004"]
