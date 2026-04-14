import os
import json
import uuid
import asyncio
import logging
from datetime import datetime
from typing import Optional, List, Dict, Any
from enum import Enum

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, DateTime, func, Text, ForeignKey
from sqlalchemy.orm import sessionmaker, declarative_base, Session
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable
import httpx

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://qa:qa@postgres:5432/qa_kit")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_SAGA_TOPIC = os.getenv("KAFKA_SAGA_TOPIC", "saga-events")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379")
NOTIFICATION_SERVICE_URL = os.getenv("NOTIFICATION_SERVICE_URL", "http://notification-service:8003")
PAYMENT_SERVICE_URL = os.getenv("PAYMENT_SERVICE_URL", "http://payment-service:8004")
INVENTORY_SERVICE_URL = os.getenv("INVENTORY_SERVICE_URL", "http://inventory-service:8005")
SERVICE_PORT = int(os.getenv("SERVICE_PORT", "8007"))

# Database setup
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()

# Models
class SagaStatus(str, Enum):
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    COMPENSATING = "compensating"
    COMPENSATED = "compensated"

class StepStatus(str, Enum):
    PENDING = "pending"
    COMPLETED = "completed"
    FAILED = "failed"
    COMPENSATED = "compensated"

class SagaStep(Base):
    __tablename__ = "saga_steps"
    
    id = Column(Integer, primary_key=True, index=True)
    saga_id = Column(String(100), nullable=False, index=True)
    step_name = Column(String(100), nullable=False)
    status = Column(String(50), nullable=False, default="pending")
    request_payload = Column(Text)
    response_payload = Column(Text)
    error_message = Column(Text)
    compensating_step_id = Column(Integer, ForeignKey("saga_steps.id"))
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    completed_at = Column(DateTime(timezone=True))

class Saga(Base):
    __tablename__ = "sagas"
    
    id = Column(Integer, primary_key=True, index=True)
    saga_id = Column(String(100), unique=True, nullable=False, index=True)
    saga_type = Column(String(100), nullable=False)  # order_creation, order_cancellation
    status = Column(String(50), nullable=False, default="running")
    current_step = Column(Integer, default=0)
    request_data = Column(Text)
    error_message = Column(Text)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    completed_at = Column(DateTime(timezone=True))

# Create tables
Base.metadata.create_all(bind=engine)

# FastAPI app
app = FastAPI(title="Saga Orchestrator", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Kafka producer
kafka_producer = None

# Pydantic models
class OrderSagaRequest(BaseModel):
    user_id: int
    items: List[Dict[str, Any]]
    total_amount: float
    payment_method: str = "stripe"

class SagaResponse(BaseModel):
    saga_id: str
    status: str
    current_step: int
    steps: List[Dict[str, Any]]

# Service clients
async def call_payment_service(endpoint: str, data: dict) -> dict:
    """Call payment service"""
    async with httpx.AsyncClient() as client:
        response = await client.post(f"{PAYMENT_SERVICE_URL}{endpoint}", json=data, timeout=30.0)
        response.raise_for_status()
        return response.json()

async def call_inventory_service(endpoint: str, data: dict) -> dict:
    """Call inventory service"""
    async with httpx.AsyncClient() as client:
        response = await client.post(f"{INVENTORY_SERVICE_URL}{endpoint}", json=data, timeout=30.0)
        response.raise_for_status()
        return response.json()

async def call_notification_service(endpoint: str, data: dict) -> dict:
    """Call notification service"""
    async with httpx.AsyncClient() as client:
        response = await client.post(f"{NOTIFICATION_SERVICE_URL}{endpoint}", json=data, timeout=30.0)
        response.raise_for_status()
        return response.json()

# Saga execution logic
class OrderSaga:
    """Order Creation Saga"""
    
    def __init__(self, db: Session, saga_id: str, request: OrderSagaRequest):
        self.db = db
        self.saga_id = saga_id
        self.request = request
        self.steps = []
        self.compensating_steps = []
    
    def add_step(self, name: str, action, compensation=None):
        """Add a step to the saga"""
        step = SagaStep(
            saga_id=self.saga_id,
            step_name=name,
            status="pending"
        )
        self.db.add(step)
        self.db.flush()
        self.steps.append({"step": step, "action": action, "compensation": compensation})
        return step
    
    async def execute(self) -> bool:
        """Execute all steps in order"""
        for i, step_info in enumerate(self.steps):
            step = step_info["step"]
            action = step_info["action"]
            
            try:
                logger.info(f"Executing step {i+1}: {step.step_name}")
                
                # Execute the action
                result = await action()
                
                step.status = "completed"
                step.response_payload = json.dumps(result)
                step.completed_at = datetime.utcnow()
                self.db.commit()
                
                logger.info(f"Step {step.step_name} completed successfully")
                
            except Exception as e:
                logger.error(f"Step {step.step_name} failed: {e}")
                step.status = "failed"
                step.error_message = str(e)
                self.db.commit()
                
                # Start compensation
                await self.compensate(i)
                return False
        
        return True
    
    async def compensate(self, failed_step_index: int):
        """Execute compensation steps in reverse order"""
        logger.info(f"Starting compensation from step {failed_step_index}")
        
        for i in range(failed_step_index, -1, -1):
            step_info = self.steps[i]
            step = step_info["step"]
            compensation = step_info["compensation"]
            
            if compensation is None:
                continue
            
            try:
                logger.info(f"Compensating step: {step.step_name}")
                await compensation(step)
                step.status = "compensated"
                self.db.commit()
            except Exception as e:
                logger.error(f"Compensation failed for {step.step_name}: {e}")
                # Log but continue with other compensations
    
    async def step_reserve_inventory(self):
        """Step 1: Reserve inventory"""
        items = self.request.items
        results = []
        
        for item in items:
            result = await call_inventory_service("/inventory/reserve", {
                "product_id": item["product_id"],
                "quantity": item["quantity"],
                "order_id": 0  # Will be set later
            })
            results.append(result)
        
        return {"reserved_items": results}
    
    async def step_create_payment(self):
        """Step 2: Create payment"""
        result = await call_payment_service("/payments", {
            "order_id": 0,  # Will be set later
            "amount": self.request.total_amount,
            "currency": "USD",
            "provider": self.request.payment_method
        })
        return {"payment": result}
    
    async def step_send_notification(self):
        """Step 3: Send confirmation notification"""
        result = await call_notification_service("/notifications", {
            "user_id": self.request.user_id,
            "type": "email",
            "channel": "order_created",
            "title": "Order Created",
            "message": f"Your order has been created successfully!"
        })
        return {"notification": result}
    
    async def compensate_inventory(self, step: SagaStep):
        """Compensate inventory reservation"""
        if step.response_payload:
            response = json.loads(step.response_payload)
            reserved_items = response.get("reserved_items", [])
            
            for item_result in reserved_items:
                if item_result.get("success"):
                    await call_inventory_service("/inventory/release", {
                        "product_id": item_result.get("product_id"),
                        "quantity": item_result.get("reserved_quantity", 0),
                        "order_id": 0
                    })
    
    async def compensate_payment(self, step: SagaStep):
        """Compensate payment (refund)"""
        if step.response_payload:
            response = json.loads(step.response_payload)
            payment = response.get("payment", {})
            payment_id = payment.get("id")
            
            if payment_id:
                await call_payment_service(f"/payments/{payment_id}/refund", {
                    "payment_id": payment_id
                })

# API Endpoints
@app.get("/health")
async def health():
    return {"status": "ok", "service": "saga-orchestrator"}

@app.post("/sagas/order", response_model=SagaResponse)
async def create_order_saga(request: OrderSagaRequest):
    """Start an order creation saga"""
    db = SessionLocal()
    try:
        saga_id = f"order_{uuid.uuid4().hex[:12]}"
        
        # Create saga record
        saga = Saga(
            saga_id=saga_id,
            saga_type="order_creation",
            status="running",
            request_data=json.dumps(request.dict())
        )
        db.add(saga)
        db.flush()
        
        # Create saga instance
        order_saga = OrderSaga(db, saga_id, request)
        
        # Define steps
        order_saga.add_step("reserve_inventory", order_saga.step_reserve_inventory, order_saga.compensate_inventory)
        order_saga.add_step("create_payment", order_saga.step_create_payment, order_saga.compensate_payment)
        order_saga.add_step("send_notification", order_saga.step_send_notification, None)
        
        db.commit()
        
        # Execute saga
        success = await order_saga.execute()
        
        # Update saga status
        if success:
            saga.status = "completed"
            saga.completed_at = datetime.utcnow()
            
            # Publish completion event
            if kafka_producer:
                kafka_producer.send(KAFKA_SAGA_TOPIC, value={
                    "type": "saga_completed",
                    "saga_id": saga_id,
                    "saga_type": saga.saga_type
                })
        else:
            saga.status = "failed"
            saga.completed_at = datetime.utcnow()
            
            # Publish failure event
            if kafka_producer:
                kafka_producer.send(KAFKA_SAGA_TOPIC, value={
                    "type": "saga_failed",
                    "saga_id": saga_id,
                    "saga_type": saga.saga_type
                })
        
        db.commit()
        
        # Get steps for response
        steps = db.query(SagaStep).filter(SagaStep.saga_id == saga_id).all()
        
        return SagaResponse(
            saga_id=saga_id,
            status=saga.status,
            current_step=saga.current_step,
            steps=[
                {
                    "name": s.step_name,
                    "status": s.status,
                    "error": s.error_message
                }
                for s in steps
            ]
        )
        
    except Exception as e:
        logger.error(f"Saga execution failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        db.close()

@app.get("/sagas/{saga_id}")
async def get_saga_status(saga_id: str):
    """Get saga status and steps"""
    db = SessionLocal()
    try:
        saga = db.query(Saga).filter(Saga.saga_id == saga_id).first()
        if not saga:
            raise HTTPException(status_code=404, detail="Saga not found")
        
        steps = db.query(SagaStep).filter(SagaStep.saga_id == saga_id).all()
        
        return {
            "saga_id": saga.saga_id,
            "saga_type": saga.saga_type,
            "status": saga.status,
            "current_step": saga.current_step,
            "created_at": saga.created_at,
            "completed_at": saga.completed_at,
            "steps": [
                {
                    "name": s.step_name,
                    "status": s.status,
                    "error": s.error_message,
                    "completed_at": s.completed_at
                }
                for s in steps
            ]
        }
    finally:
        db.close()

@app.on_event("startup")
async def startup_event():
    global kafka_producer
    
    try:
        kafka_producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        logger.info("Kafka producer initialized")
    except NoBrokersAvailable:
        logger.warning("Kafka not available at startup")
    
    logger.info("Saga orchestrator started")

@app.on_event("shutdown")
async def shutdown_event():
    if kafka_producer:
        kafka_producer.close()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)
