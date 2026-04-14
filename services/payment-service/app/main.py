import os
import json
import uuid
import asyncio
import logging
from datetime import datetime
from typing import Optional, Dict, Any
from enum import Enum

from fastapi import FastAPI, HTTPException, Depends, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, Column, Integer, String, DateTime, func, Numeric, Text, ForeignKey, Boolean
from sqlalchemy.orm import sessionmaker, declarative_base, Session
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable
import redis.asyncio as redis
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://qa:qa@postgres:5432/qa_kit")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_PAYMENT_TOPIC = os.getenv("KAFKA_PAYMENT_TOPIC", "payments")
KAFKA_ORDER_TOPIC = os.getenv("KAFKA_ORDER_TOPIC", "order-events-v2")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379")
SERVICE_PORT = int(os.getenv("SERVICE_PORT", "8004"))
STRIPE_API_KEY = os.getenv("STRIPE_API_KEY", "sk_test_placeholder")
RATE_LIMIT_PER_MINUTE = int(os.getenv("RATE_LIMIT_PER_MINUTE", "100"))

# Database setup
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()

# Models
class PaymentStatus(str, Enum):
    PENDING = "pending"
    COMPLETED = "completed"
    FAILED = "failed"
    REFUNDED = "refunded"

class Payment(Base):
    __tablename__ = "payments"
    id = Column(Integer, primary_key=True, index=True)
    order_id = Column(Integer, ForeignKey("orders.id"), nullable=False, unique=True, index=True)
    amount = Column(Numeric(10, 2), nullable=False)
    currency = Column(String(3), default="USD")
    provider = Column(String(50))
    transaction_id = Column(String(255), unique=True)
    status = Column(String(50), nullable=False, default="pending")
    error_message = Column(Text)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())

class Order(Base):
    __tablename__ = "orders"
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, nullable=False, index=True)
    status = Column(String(50), nullable=False, default="created")
    total_amount = Column(Numeric(10, 2), default=0)

class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    id = Column(Integer, primary_key=True, index=True)
    event_type = Column(String(100), nullable=False)
    payload = Column(Text, nullable=False)
    topic = Column(String(200), nullable=False)
    status = Column(String(50), default="pending")
    retry_count = Column(Integer, default=0)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

# Create tables
Base.metadata.create_all(bind=engine)

# FastAPI app
app = FastAPI(title="Payment Service", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Rate limiting
limiter = Limiter(key_func=get_remote_address)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# Redis for caching and circuit breaker
redis_client = None

# Kafka producer
kafka_producer = None

# Circuit breaker state
circuit_breaker = {
    "failure_count": 0,
    "failure_threshold": 5,
    "recovery_timeout": 30,
    "last_failure_time": None,
    "state": "closed"  # closed, open, half-open
}

# Pydantic models
class PaymentCreate(BaseModel):
    order_id: int
    amount: float
    currency: str = "USD"
    provider: str = "stripe"
    card_token: Optional[str] = None

class PaymentResponse(BaseModel):
    id: int
    order_id: int
    amount: float
    currency: str
    provider: str
    transaction_id: Optional[str]
    status: str
    created_at: datetime

class RefundRequest(BaseModel):
    payment_id: int
    amount: Optional[float] = None  # Full refund if None
    reason: Optional[str] = None

# Helper functions
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

async def check_circuit_breaker() -> bool:
    """Check if circuit breaker allows requests"""
    global circuit_breaker
    
    if circuit_breaker["state"] == "closed":
        return True
    
    if circuit_breaker["state"] == "open":
        if datetime.utcnow().timestamp() - circuit_breaker["last_failure_time"] > circuit_breaker["recovery_timeout"]:
            circuit_breaker["state"] = "half-open"
            logger.info("Circuit breaker moved to half-open state")
            return True
        return False
    
    if circuit_breaker["state"] == "half-open":
        return True
    
    return True

def record_success():
    """Record successful payment processing"""
    global circuit_breaker
    circuit_breaker["failure_count"] = 0
    circuit_breaker["state"] = "closed"

def record_failure():
    """Record failed payment processing"""
    global circuit_breaker
    circuit_breaker["failure_count"] += 1
    circuit_breaker["last_failure_time"] = datetime.utcnow().timestamp()
    
    if circuit_breaker["failure_count"] >= circuit_breaker["failure_threshold"]:
        circuit_breaker["state"] = "open"
        logger.warning(f"Circuit breaker opened after {circuit_breaker['failure_count']} failures")

# Payment processing functions
async def process_stripe_payment(payment: Payment, card_token: Optional[str] = None) -> Dict[str, Any]:
    """Simulate Stripe payment processing"""
    # In real implementation, would call Stripe API
    await asyncio.sleep(0.1)  # Simulate API call
    
    # Simulate success/failure
    import random
    if random.random() < 0.9:  # 90% success rate
        transaction_id = f"stripe_{uuid.uuid4().hex}"
        return {"success": True, "transaction_id": transaction_id}
    else:
        return {"success": False, "error": "Payment declined by Stripe"}

async def process_paypal_payment(payment: Payment) -> Dict[str, Any]:
    """Simulate PayPal payment processing"""
    await asyncio.sleep(0.1)
    
    import random
    if random.random() < 0.85:  # 85% success rate
        transaction_id = f"paypal_{uuid.uuid4().hex}"
        return {"success": True, "transaction_id": transaction_id}
    else:
        return {"success": False, "error": "PayPal payment failed"}

async def publish_payment_event(event_type: str, payment: Payment, error_message: Optional[str] = None):
    """Publish payment event to Kafka"""
    if kafka_producer:
        event = {
            "type": event_type,
            "payment_id": payment.id,
            "order_id": payment.order_id,
            "amount": float(payment.amount),
            "currency": payment.currency,
            "provider": payment.provider,
            "status": payment.status,
            "transaction_id": payment.transaction_id,
            "error_message": error_message,
            "timestamp": datetime.utcnow().isoformat()
        }
        
        try:
            kafka_producer.send(KAFKA_PAYMENT_TOPIC, value=event)
            
            # Also save to outbox for reliability
            db = SessionLocal()
            try:
                outbox = OutboxEvent(
                    event_type=event_type,
                    payload=json.dumps(event),
                    topic=KAFKA_PAYMENT_TOPIC,
                    status="published"
                )
                db.add(outbox)
                db.commit()
            finally:
                db.close()
                
            logger.info(f"Published {event_type} event for payment {payment.id}")
        except Exception as e:
            logger.error(f"Failed to publish payment event: {e}")

# API Endpoints
@app.get("/health")
@limiter.limit(f"{RATE_LIMIT_PER_MINUTE}/minute")
async def health(request: Request):
    return {
        "status": "ok",
        "service": "payment-service",
        "circuit_breaker_state": circuit_breaker["state"]
    }

@app.post("/payments", response_model=PaymentResponse)
@limiter.limit(f"{RATE_LIMIT_PER_MINUTE}/minute")
async def create_payment(payment_request: PaymentCreate, request: Request):
    """Create and process a new payment"""
    
    # Check circuit breaker
    if not await check_circuit_breaker():
        raise HTTPException(status_code=503, detail="Payment service temporarily unavailable")
    
    db = SessionLocal()
    try:
        # Check if order exists
        order = db.query(Order).filter(Order.id == payment_request.order_id).first()
        if not order:
            raise HTTPException(status_code=404, detail="Order not found")
        
        # Check if payment already exists for this order
        existing_payment = db.query(Payment).filter(Payment.order_id == payment_request.order_id).first()
        if existing_payment:
            raise HTTPException(status_code=400, detail="Payment already exists for this order")
        
        # Create payment record
        payment = Payment(
            order_id=payment_request.order_id,
            amount=payment_request.amount,
            currency=payment_request.currency,
            provider=payment_request.provider,
            status=PaymentStatus.PENDING.value
        )
        db.add(payment)
        db.commit()
        db.refresh(payment)
        
        # Process payment based on provider
        try:
            if payment_request.provider == "stripe":
                result = await process_stripe_payment(payment, payment_request.card_token)
            elif payment_request.provider == "paypal":
                result = await process_paypal_payment(payment)
            else:
                result = await process_stripe_payment(payment)  # Default to Stripe
            
            if result.get("success"):
                payment.status = PaymentStatus.COMPLETED.value
                payment.transaction_id = result["transaction_id"]
                record_success()
                
                # Publish success event
                await publish_payment_event("payment_completed", payment)
                
                logger.info(f"Payment {payment.id} completed successfully")
            else:
                payment.status = PaymentStatus.FAILED.value
                payment.error_message = result.get("error", "Unknown error")
                record_failure()
                
                # Publish failure event
                await publish_payment_event("payment_failed", payment, payment.error_message)
                
                logger.warning(f"Payment {payment.id} failed: {payment.error_message}")
                
        except Exception as e:
            payment.status = PaymentStatus.FAILED.value
            payment.error_message = str(e)
            record_failure()
            
            await publish_payment_event("payment_failed", payment, str(e))
            logger.error(f"Payment {payment.id} processing error: {e}")
        
        db.commit()
        db.refresh(payment)
        
        if payment.status == PaymentStatus.FAILED.value:
            raise HTTPException(status_code=400, detail=payment.error_message)
        
        return payment
        
    finally:
        db.close()

@app.get("/payments/{payment_id}", response_model=PaymentResponse)
@limiter.limit(f"{RATE_LIMIT_PER_MINUTE}/minute")
async def get_payment(payment_id: int, request: Request):
    """Get payment details"""
    db = SessionLocal()
    try:
        payment = db.query(Payment).filter(Payment.id == payment_id).first()
        if not payment:
            raise HTTPException(status_code=404, detail="Payment not found")
        return payment
    finally:
        db.close()

@app.get("/orders/{order_id}/payments", response_model=Optional[PaymentResponse])
@limiter.limit(f"{RATE_LIMIT_PER_MINUTE}/minute")
async def get_order_payment(order_id: int, request: Request):
    """Get payment for an order"""
    db = SessionLocal()
    try:
        payment = db.query(Payment).filter(Payment.order_id == order_id).first()
        return payment
    finally:
        db.close()

@app.post("/payments/{payment_id}/refund", response_model=PaymentResponse)
@limiter.limit(f"{RATE_LIMIT_PER_MINUTE}/minute")
async def refund_payment(payment_id: int, refund_request: RefundRequest, request: Request):
    """Process a refund for a payment"""
    
    if not await check_circuit_breaker():
        raise HTTPException(status_code=503, detail="Payment service temporarily unavailable")
    
    db = SessionLocal()
    try:
        payment = db.query(Payment).filter(Payment.id == payment_id).first()
        if not payment:
            raise HTTPException(status_code=404, detail="Payment not found")
        
        if payment.status != PaymentStatus.COMPLETED.value:
            raise HTTPException(status_code=400, detail="Can only refund completed payments")
        
        # Process refund (simplified)
        payment.status = PaymentStatus.REFUNDED.value
        
        # Publish refund event
        await publish_payment_event("payment_refunded", payment)
        
        db.commit()
        db.refresh(payment)
        
        logger.info(f"Payment {payment_id} refunded")
        return payment
        
    finally:
        db.close()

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
    
    logger.info("Payment service started")

@app.on_event("shutdown")
async def shutdown_event():
    if kafka_producer:
        kafka_producer.close()
    if redis_client:
        await redis_client.close()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)
