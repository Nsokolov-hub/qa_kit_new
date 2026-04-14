import os
import json
import asyncio
import logging
from datetime import datetime
from typing import List, Optional

from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, declarative_base, Session
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
import redis.asyncio as redis

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://qa:qa@postgres:5432/qa_kit")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_NOTIFICATION_TOPIC = os.getenv("KAFKA_NOTIFICATION_TOPIC", "notifications")
KAFKA_CONSUMER_TOPICS = os.getenv("KAFKA_CONSUMER_TOPICS", "order_events,payment_events").split(",")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379")
SERVICE_PORT = int(os.getenv("SERVICE_PORT", "8003"))

# Database setup
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()

# Models
from sqlalchemy import Column, Integer, String, DateTime, func, ForeignKey, Boolean, Text

class Notification(Base):
    __tablename__ = "notifications"
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    type = Column(String(50), nullable=False)
    channel = Column(String(50), nullable=False)
    title = Column(String(200))
    message = Column(Text, nullable=False)
    is_read = Column(Boolean, default=False)
    sent_at = Column(DateTime(timezone=True))
    created_at = Column(DateTime(timezone=True), server_default=func.now())

class User(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True, index=True)
    email = Column(String(255), unique=True, nullable=False)
    name = Column(String(100), nullable=False)
    phone = Column(String(20))

# Create tables
Base.metadata.create_all(bind=engine)

# FastAPI app
app = FastAPI(title="Notification Service", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Redis for rate limiting and caching
redis_client = None

# Kafka producer
kafka_producer = None

# Pydantic models
class NotificationCreate(BaseModel):
    user_id: int
    type: str  # email, sms, push
    channel: str
    title: Optional[str] = None
    message: str

class NotificationResponse(BaseModel):
    id: int
    user_id: int
    type: str
    channel: str
    title: Optional[str]
    message: str
    is_read: bool
    created_at: datetime

class BulkNotificationRequest(BaseModel):
    user_ids: List[int]
    type: str
    channel: str
    title: Optional[str] = None
    message: str

# Kafka consumer for event-driven notifications
async def consume_kafka_events():
    """Consume events from Kafka and create notifications"""
    global kafka_producer
    
    while True:
        try:
            consumer = KafkaConsumer(
                *KAFKA_CONSUMER_TOPICS,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id="notification_service_group",
                consumer_timeout_ms=1000
            )
            
            logger.info(f"Consuming from topics: {KAFKA_CONSUMER_TOPICS}")
            
            for message in consumer:
                try:
                    event = message.value
                    event_type = event.get("type", "")
                    
                    # Handle different event types
                    if event_type == "order_created":
                        await handle_order_created(event)
                    elif event_type == "order_status_changed":
                        await handle_order_status_changed(event)
                    elif event_type == "payment_completed":
                        await handle_payment_completed(event)
                    elif event_type == "payment_failed":
                        await handle_payment_failed(event)
                    elif event_type == "inventory_low":
                        await handle_inventory_low(event)
                        
                except Exception as e:
                    logger.error(f"Error processing Kafka message: {e}")
                    
        except NoBrokersAvailable:
            logger.warning("Kafka not available, retrying in 5 seconds...")
            await asyncio.sleep(5)
        except Exception as e:
            logger.error(f"Kafka consumer error: {e}")
            await asyncio.sleep(5)

async def handle_order_created(event: dict):
    """Handle order created event"""
    order_id = event.get("order_id")
    customer = event.get("customer", "Customer")
    
    db = SessionLocal()
    try:
        # Find user by email (in real scenario, would use user_id)
        user = db.query(User).filter(User.email.contains(customer)).first()
        if user:
            notification = Notification(
                user_id=user.id,
                type="email",
                channel="order_created",
                title="Order Created",
                message=f"Your order #{order_id} has been created successfully!"
            )
            db.add(notification)
            db.commit()
            
            # Publish to notification-events topic
            if kafka_producer:
                kafka_producer.send(
                    "notification-events",
                    value={
                        "type": "notification_sent",
                        "notification_id": notification.id,
                        "user_id": user.id,
                        "channel": "order_created"
                    }
                )
    finally:
        db.close()

async def handle_order_status_changed(event: dict):
    """Handle order status changed event"""
    order_id = event.get("order_id")
    status = event.get("status", "unknown")
    
    db = SessionLocal()
    try:
        user = db.query(User).first()  # Simplified for demo
        if user:
            notification = Notification(
                user_id=user.id,
                type="email",
                channel="order_status_changed",
                title="Order Status Updated",
                message=f"Your order #{order_id} status has been updated to: {status}"
            )
            db.add(notification)
            db.commit()
    finally:
        db.close()

async def handle_payment_completed(event: dict):
    """Handle payment completed event"""
    order_id = event.get("order_id")
    
    db = SessionLocal()
    try:
        user = db.query(User).first()
        if user:
            notification = Notification(
                user_id=user.id,
                type="email",
                channel="payment_success",
                title="Payment Successful",
                message=f"Payment for order #{order_id} has been processed successfully!"
            )
            db.add(notification)
            db.commit()
    finally:
        db.close()

async def handle_payment_failed(event: dict):
    """Handle payment failed event"""
    order_id = event.get("order_id")
    error = event.get("error_message", "Unknown error")
    
    db = SessionLocal()
    try:
        user = db.query(User).first()
        if user:
            notification = Notification(
                user_id=user.id,
                type="email",
                channel="payment_failed",
                title="Payment Failed",
                message=f"Payment for order #{order_id} failed: {error}"
            )
            db.add(notification)
            db.commit()
    finally:
        db.close()

async def handle_inventory_low(event: dict):
    """Handle low inventory alert"""
    product_name = event.get("product_name", "Unknown product")
    quantity = event.get("quantity", 0)
    
    # Send admin notification
    db = SessionLocal()
    try:
        user = db.query(User).first()
        if user:
            notification = Notification(
                user_id=user.id,
                type="push",
                channel="inventory_alert",
                title="Low Stock Alert",
                message=f"Product '{product_name}' is running low! Only {quantity} items left."
            )
            db.add(notification)
            db.commit()
    finally:
        db.close()

# API Endpoints
@app.get("/health")
async def health():
    return {"status": "ok", "service": "notification-service"}

@app.post("/notifications", response_model=NotificationResponse)
async def create_notification(notification: NotificationCreate):
    """Create a new notification"""
    db = SessionLocal()
    try:
        # Check if user exists
        user = db.query(User).filter(User.id == notification.user_id).first()
        if not user:
            raise HTTPException(status_code=404, detail="User not found")
        
        db_notification = Notification(
            user_id=notification.user_id,
            type=notification.type,
            channel=notification.channel,
            title=notification.title,
            message=notification.message
        )
        db.add(db_notification)
        db.commit()
        db.refresh(db_notification)
        
        # Publish event
        if kafka_producer:
            kafka_producer.send(
                "notification-events",
                value={
                    "type": "notification_created",
                    "notification_id": db_notification.id,
                    "user_id": notification.user_id
                }
            )
        
        return db_notification
    finally:
        db.close()

@app.get("/notifications/{user_id}", response_model=List[NotificationResponse])
async def get_user_notifications(user_id: int, unread_only: bool = False):
    """Get notifications for a user"""
    db = SessionLocal()
    try:
        query = db.query(Notification).filter(Notification.user_id == user_id)
        if unread_only:
            query = query.filter(Notification.is_read == False)
        notifications = query.order_by(Notification.created_at.desc()).limit(50).all()
        return notifications
    finally:
        db.close()

@app.post("/notifications/{notification_id}/read")
async def mark_as_read(notification_id: int):
    """Mark notification as read"""
    db = SessionLocal()
    try:
        notification = db.query(Notification).filter(Notification.id == notification_id).first()
        if not notification:
            raise HTTPException(status_code=404, detail="Notification not found")
        
        notification.is_read = True
        notification.sent_at = datetime.utcnow()
        db.commit()
        
        return {"status": "success", "notification_id": notification_id}
    finally:
        db.close()

@app.post("/notifications/bulk")
async def send_bulk_notifications(request: BulkNotificationRequest, background_tasks: BackgroundTasks):
    """Send bulk notifications to multiple users"""
    db = SessionLocal()
    try:
        created_count = 0
        for user_id in request.user_ids:
            user = db.query(User).filter(User.id == user_id).first()
            if user:
                notification = Notification(
                    user_id=user_id,
                    type=request.type,
                    channel=request.channel,
                    title=request.title,
                    message=request.message
                )
                db.add(notification)
                created_count += 1
        
        db.commit()
        
        # Send to Kafka asynchronously
        background_tasks.add_task(
            publish_bulk_event,
            request.user_ids,
            request.channel
        )
        
        return {"status": "success", "notifications_created": created_count}
    finally:
        db.close()

async def publish_bulk_event(user_ids: List[int], channel: str):
    """Publish bulk notification event to Kafka"""
    if kafka_producer:
        kafka_producer.send(
            "notification-events",
            value={
                "type": "bulk_notification_sent",
                "user_count": len(user_ids),
                "channel": channel
            }
        )

@app.on_event("startup")
async def startup_event():
    global redis_client, kafka_producer
    
    # Connect to Redis
    try:
        redis_client = redis.from_url(REDIS_URL)
        logger.info("Connected to Redis")
    except Exception as e:
        logger.warning(f"Failed to connect to Redis: {e}")
    
    # Setup Kafka producer
    try:
        kafka_producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        logger.info("Kafka producer initialized")
    except NoBrokersAvailable:
        logger.warning("Kafka not available at startup")
    
    # Start Kafka consumer in background
    asyncio.create_task(consume_kafka_events())
    logger.info("Notification service started")

@app.on_event("shutdown")
async def shutdown_event():
    if kafka_producer:
        kafka_producer.close()
    if redis_client:
        await redis_client.close()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)
