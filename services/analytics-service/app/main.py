import os
import json
import asyncio
import logging
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, DateTime, func, ForeignKey, Boolean, Text
from sqlalchemy.orm import sessionmaker, declarative_base, Session
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from elasticsearch import Elasticsearch, helpers

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://qa:qa@postgres:5432/qa_kit")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_ANALYTICS_TOPIC = os.getenv("KAFKA_ANALYTICS_TOPIC", "analytics")
KAFKA_CONSUMER_TOPICS = os.getenv("KAFKA_CONSUMER_TOPICS", "order_events,payment_events,inventory-events,notification-events").split(",")
ELASTICSEARCH_HOST = os.getenv("ELASTICSEARCH_HOST", "http://elasticsearch:9200")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379")
SERVICE_PORT = int(os.getenv("SERVICE_PORT", "8006"))

# Database setup
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()

# Models
class AnalyticsEvent(Base):
    __tablename__ = "analytics_events"
    id = Column(Integer, primary_key=True, index=True)
    event_type = Column(String(100), nullable=False, index=True)
    event_source = Column(String(100))
    user_id = Column(Integer, index=True)
    order_id = Column(Integer, index=True)
    properties = Column(Text)  # JSON properties
    processed = Column(Boolean, default=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    processed_at = Column(DateTime(timezone=True))

# Create tables
Base.metadata.create_all(bind=engine)

# Elasticsearch client
es_client = None

# FastAPI app
app = FastAPI(title="Analytics Service", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Pydantic models
class AnalyticsQuery(BaseModel):
    event_type: Optional[str] = None
    start_date: Optional[datetime] = None
    end_date: Optional[datetime] = None
    user_id: Optional[int] = None
    aggregation: Optional[str] = "count"  # count, sum, avg

class DashboardMetrics(BaseModel):
    total_orders: int
    total_revenue: float
    conversion_rate: float
    average_order_value: float
    orders_by_status: Dict[str, int]

# Kafka consumer for analytics events
async def consume_analytics_events():
    """Consume events from all topics and store in ES"""
    while True:
        try:
            consumer = KafkaConsumer(
                *KAFKA_CONSUMER_TOPICS,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id="analytics_service_group",
                consumer_timeout_ms=1000
            )
            
            logger.info(f"Consuming analytics events from: {KAFKA_CONSUMER_TOPICS}")
            
            for message in consumer:
                try:
                    event = message.value
                    await process_analytics_event(event)
                except Exception as e:
                    logger.error(f"Error processing Kafka message: {e}")
                    
        except NoBrokersAvailable:
            logger.warning("Kafka not available, retrying...")
            await asyncio.sleep(5)
        except Exception as e:
            logger.error(f"Kafka consumer error: {e}")
            await asyncio.sleep(5)

async def process_analytics_event(event: dict):
    """Process and store analytics event"""
    global es_client
    
    event_type = event.get("type", "unknown")
    timestamp = event.get("timestamp", datetime.utcnow().isoformat())
    
    # Store in PostgreSQL
    db = SessionLocal()
    try:
        db_event = AnalyticsEvent(
            event_type=event_type,
            event_source="kafka",
            user_id=event.get("user_id"),
            order_id=event.get("order_id"),
            properties=json.dumps(event),
            processed=False
        )
        db.add(db_event)
        db.commit()
        db.refresh(db_event)
        
        # Index in Elasticsearch
        if es_client:
            try:
                doc = {
                    "event_type": event_type,
                    "timestamp": timestamp,
                    "user_id": event.get("user_id"),
                    "order_id": event.get("order_id"),
                    "data": event
                }
                
                helpers.bulk(es_client, [{
                    "_index": "analytics-events",
                    "_source": doc
                }])
                
                db_event.processed = True
                db_event.processed_at = datetime.utcnow()
                db.commit()
                
                logger.debug(f"Indexed event {db_event.id} in Elasticsearch")
            except Exception as es_error:
                logger.error(f"Elasticsearch indexing error: {es_error}")
                
    finally:
        db.close()

# API Endpoints
@app.get("/health")
async def health():
    es_status = "connected" if es_client and es_client.ping() else "disconnected"
    return {"status": "ok", "service": "analytics-service", "elasticsearch": es_status}

@app.get("/analytics/events")
async def get_events(
    event_type: Optional[str] = None,
    user_id: Optional[int] = None,
    limit: int = Query(default=100, le=1000)
):
    """Get analytics events from database"""
    db = SessionLocal()
    try:
        query = db.query(AnalyticsEvent)
        
        if event_type:
            query = query.filter(AnalyticsEvent.event_type == event_type)
        if user_id:
            query = query.filter(AnalyticsEvent.user_id == user_id)
        
        events = query.order_by(AnalyticsEvent.created_at.desc()).limit(limit).all()
        
        return [
            {
                "id": e.id,
                "event_type": e.event_type,
                "user_id": e.user_id,
                "order_id": e.order_id,
                "properties": json.loads(e.properties) if e.properties else {},
                "created_at": e.created_at
            }
            for e in events
        ]
    finally:
        db.close()

@app.get("/analytics/metrics/dashboard")
async def get_dashboard_metrics(days: int = 7):
    """Get dashboard metrics for the last N days"""
    db = SessionLocal()
    try:
        start_date = datetime.utcnow() - timedelta(days=days)
        
        # Total orders
        total_orders = db.query(AnalyticsEvent).filter(
            AnalyticsEvent.event_type.in_(["order_created", "order_status_changed"]),
            AnalyticsEvent.created_at >= start_date
        ).count()
        
        # Total revenue (from payment events)
        payment_events = db.query(AnalyticsEvent).filter(
            AnalyticsEvent.event_type == "payment_completed",
            AnalyticsEvent.created_at >= start_date
        ).all()
        
        total_revenue = sum(
            json.loads(e.properties).get("amount", 0) 
            for e in payment_events 
            if e.properties
        )
        
        # Orders by status
        status_counts = {}
        status_events = db.query(AnalyticsEvent).filter(
            AnalyticsEvent.event_type == "order_status_changed",
            AnalyticsEvent.created_at >= start_date
        ).all()
        
        for event in status_events:
            if event.properties:
                status = json.loads(event.properties).get("status", "unknown")
                status_counts[status] = status_counts.get(status, 0) + 1
        
        # Calculate metrics
        conversion_rate = (status_counts.get("delivered", 0) / total_orders * 100) if total_orders > 0 else 0
        avg_order_value = (total_revenue / total_orders) if total_orders > 0 else 0
        
        return {
            "period_days": days,
            "total_orders": total_orders,
            "total_revenue": total_revenue,
            "conversion_rate": round(conversion_rate, 2),
            "average_order_value": round(avg_order_value, 2),
            "orders_by_status": status_counts
        }
    finally:
        db.close()

@app.get("/analytics/search")
async def search_analytics(query: str, size: int = 10):
    """Search analytics events in Elasticsearch"""
    if not es_client:
        raise HTTPException(status_code=503, detail="Elasticsearch not available")
    
    try:
        search_query = {
            "query": {
                "multi_match": {
                    "query": query,
                    "fields": ["event_type", "data.customer", "data.status"]
                }
            },
            "size": size,
            "sort": [{"timestamp": "desc"}]
        }
        
        response = es_client.search(index="analytics-events", body=search_query)
        
        hits = response.get("hits", {}).get("hits", [])
        return {
            "total": response.get("hits", {}).get("total", {}).get("value", 0),
            "results": [hit["_source"] for hit in hits]
        }
    except Exception as e:
        logger.error(f"Elasticsearch search error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/analytics/aggregations/{event_type}")
async def get_aggregations(event_type: str, interval: str = "day"):
    """Get aggregations for a specific event type"""
    if not es_client:
        raise HTTPException(status_code=503, detail="Elasticsearch not available")
    
    date_histogram_field = "timestamp"
    
    agg_query = {
        "size": 0,
        "query": {"term": {"event_type": event_type}},
        "aggs": {
            "events_over_time": {
                "date_histogram": {
                    "field": date_histogram_field,
                    "calendar_interval": interval
                }
            }
        }
    }
    
    try:
        response = es_client.search(index="analytics-events", body=agg_query)
        buckets = response.get("aggregations", {}).get("events_over_time", {}).get("buckets", [])
        
        return {
            "event_type": event_type,
            "interval": interval,
            "data": [
                {
                    "date": bucket["key_as_string"],
                    "count": bucket["doc_count"]
                }
                for bucket in buckets
            ]
        }
    except Exception as e:
        logger.error(f"Elasticsearch aggregation error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/analytics/index/rebuild")
async def rebuild_index():
    """Rebuild Elasticsearch index from database"""
    global es_client
    
    if not es_client:
        raise HTTPException(status_code=503, detail="Elasticsearch not available")
    
    db = SessionLocal()
    try:
        # Delete existing index
        if es_client.indices.exists(index="analytics-events"):
            es_client.indices.delete(index="analytics-events")
        
        # Create new index with mapping
        mapping = {
            "mappings": {
                "properties": {
                    "event_type": {"type": "keyword"},
                    "timestamp": {"type": "date"},
                    "user_id": {"type": "integer"},
                    "order_id": {"type": "integer"},
                    "data": {"type": "object"}
                }
            }
        }
        es_client.indices.create(index="analytics-events", body=mapping)
        
        # Reindex from database
        events = db.query(AnalyticsEvent).filter(
            AnalyticsEvent.processed == True
        ).all()
        
        actions = []
        for event in events:
            doc = {
                "event_type": event.event_type,
                "timestamp": event.created_at.isoformat(),
                "user_id": event.user_id,
                "order_id": event.order_id,
                "data": json.loads(event.properties) if event.properties else {}
            }
            actions.append({
                "_index": "analytics-events",
                "_source": doc
            })
        
        if actions:
            helpers.bulk(es_client, actions)
        
        return {"status": "success", "indexed_count": len(actions)}
    finally:
        db.close()

@app.on_event("startup")
async def startup_event():
    global es_client
    
    # Connect to Elasticsearch
    try:
        es_client = Elasticsearch([ELASTICSEARCH_HOST])
        if es_client.ping():
            logger.info("Connected to Elasticsearch")
            
            # Create index if not exists
            if not es_client.indices.exists(index="analytics-events"):
                mapping = {
                    "mappings": {
                        "properties": {
                            "event_type": {"type": "keyword"},
                            "timestamp": {"type": "date"},
                            "user_id": {"type": "integer"},
                            "order_id": {"type": "integer"},
                            "data": {"type": "object"}
                        }
                    }
                }
                es_client.indices.create(index="analytics-events", body=mapping)
                logger.info("Created analytics-events index")
        else:
            logger.warning("Elasticsearch ping failed")
    except Exception as e:
        logger.warning(f"Failed to connect to Elasticsearch: {e}")
    
    # Start Kafka consumer
    asyncio.create_task(consume_analytics_events())
    logger.info("Analytics service started")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)
