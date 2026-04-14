import os
import json
import asyncio
import logging
from datetime import datetime
from typing import Optional, List
from enum import Enum

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, DateTime, func, ForeignKey, Numeric, Boolean
from sqlalchemy.orm import sessionmaker, declarative_base, Session
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable
import redis.asyncio as redis

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://qa:qa@postgres:5432/qa_kit")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_INVENTORY_TOPIC = os.getenv("KAFKA_INVENTORY_TOPIC", "inventory")
KAFKA_CONSUMER_TOPICS = os.getenv("KAFKA_CONSUMER_TOPICS", "order-events-v2,payment-events").split(",")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379")
SERVICE_PORT = int(os.getenv("SERVICE_PORT", "8005"))
LOW_STOCK_THRESHOLD = int(os.getenv("LOW_STOCK_THRESHOLD", "10"))

# Database setup
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()

# Models
class Product(Base):
    __tablename__ = "products"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String(200), nullable=False)
    description = Column(String)
    price = Column(Numeric(10, 2), nullable=False)
    is_active = Column(Boolean, default=True)

class Inventory(Base):
    __tablename__ = "inventory"
    id = Column(Integer, primary_key=True, index=True)
    product_id = Column(Integer, ForeignKey("products.id"), nullable=False, unique=True)
    quantity = Column(Integer, nullable=False, default=0)
    reserved_quantity = Column(Integer, nullable=False, default=0)
    warehouse_location = Column(String(100))
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())

class Order(Base):
    __tablename__ = "orders"
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, nullable=False)
    status = Column(String(50), default="created")

class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    id = Column(Integer, primary_key=True, index=True)
    event_type = Column(String(100), nullable=False)
    payload = Column(String, nullable=False)
    topic = Column(String(200), nullable=False)
    status = Column(String(50), default="pending")
    created_at = Column(DateTime(timezone=True), server_default=func.now())

# Create tables
Base.metadata.create_all(bind=engine)

# FastAPI app
app = FastAPI(title="Inventory Service", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Redis for caching inventory
redis_client = None
kafka_producer = None

# Pydantic models
class ProductCreate(BaseModel):
    name: str
    description: Optional[str] = None
    price: float
    initial_quantity: int = 0
    warehouse_location: Optional[str] = None

class InventoryUpdate(BaseModel):
    quantity: int
    reason: Optional[str] = None

class ReservationRequest(BaseModel):
    product_id: int
    quantity: int
    order_id: int

class ReservationResponse(BaseModel):
    success: bool
    product_id: int
    reserved_quantity: int
    available_quantity: int
    message: str

# Helper functions
def get_available_quantity(inv: Inventory) -> int:
    return inv.quantity - inv.reserved_quantity

async def publish_inventory_event(event_type: str, data: dict):
    """Publish inventory event to Kafka"""
    if kafka_producer:
        event = {
            "type": event_type,
            **data,
            "timestamp": datetime.utcnow().isoformat()
        }
        
        try:
            kafka_producer.send(KAFKA_INVENTORY_TOPIC, value=event)
            
            # Save to outbox
            db = SessionLocal()
            try:
                outbox = OutboxEvent(
                    event_type=event_type,
                    payload=json.dumps(event),
                    topic=KAFKA_INVENTORY_TOPIC,
                    status="published"
                )
                db.add(outbox)
                db.commit()
            finally:
                db.close()
                
            logger.info(f"Published {event_type} event")
        except Exception as e:
            logger.error(f"Failed to publish inventory event: {e}")

async def check_low_stock(product_id: int, quantity: int):
    """Check and alert for low stock"""
    if quantity <= LOW_STOCK_THRESHOLD:
        await publish_inventory_event("inventory_low", {
            "product_id": product_id,
            "quantity": quantity,
            "threshold": LOW_STOCK_THRESHOLD
        })
        logger.warning(f"Low stock alert for product {product_id}: {quantity} items")

# Kafka consumer for order events
async def consume_order_events():
    """Consume order events and update inventory"""
    while True:
        try:
            consumer = KafkaConsumer(
                *KAFKA_CONSUMER_TOPICS,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id="inventory_service_group",
                consumer_timeout_ms=1000
            )
            
            logger.info(f"Consuming inventory events from: {KAFKA_CONSUMER_TOPICS}")
            
            for message in consumer:
                try:
                    event = message.value
                    event_type = event.get("type", "")
                    
                    if event_type == "order_created":
                        await handle_order_created(event)
                    elif event_type == "payment_completed":
                        await handle_payment_completed(event)
                    elif event_type == "order_cancelled":
                        await handle_order_cancelled(event)
                        
                except Exception as e:
                    logger.error(f"Error processing Kafka message: {e}")
                    
        except NoBrokersAvailable:
            logger.warning("Kafka not available, retrying...")
            await asyncio.sleep(5)
        except Exception as e:
            logger.error(f"Kafka consumer error: {e}")
            await asyncio.sleep(5)

async def handle_order_created(event: dict):
    """Handle order created - reserve inventory"""
    order_id = event.get("order_id")
    # In real scenario, would have order items with product IDs
    logger.info(f"Order {order_id} created - would reserve inventory")

async def handle_payment_completed(event: dict):
    """Handle payment completed - confirm reservation"""
    order_id = event.get("order_id")
    logger.info(f"Payment for order {order_id} completed - confirming inventory")

async def handle_order_cancelled(event: dict):
    """Handle order cancelled - release reservation"""
    order_id = event.get("order_id")
    logger.info(f"Order {order_id} cancelled - releasing inventory")

# API Endpoints
@app.get("/health")
async def health():
    return {"status": "ok", "service": "inventory-service"}

@app.post("/products", response_model=dict)
async def create_product(product: ProductCreate):
    """Create a new product with inventory"""
    db = SessionLocal()
    try:
        # Create product
        db_product = Product(
            name=product.name,
            description=product.description,
            price=product.price,
            is_active=True
        )
        db.add(db_product)
        db.flush()
        
        # Create inventory record
        db_inventory = Inventory(
            product_id=db_product.id,
            quantity=product.initial_quantity,
            reserved_quantity=0,
            warehouse_location=product.warehouse_location
        )
        db.add(db_inventory)
        db.commit()
        db.refresh(db_product)
        db.refresh(db_inventory)
        
        # Publish event
        await publish_inventory_event("product_created", {
            "product_id": db_product.id,
            "name": db_product.name,
            "initial_quantity": product.initial_quantity
        })
        
        return {
            "id": db_product.id,
            "name": db_product.name,
            "price": float(db_product.price),
            "quantity": db_inventory.quantity
        }
    finally:
        db.close()

@app.get("/products/{product_id}/inventory")
async def get_product_inventory(product_id: int):
    """Get inventory for a product"""
    db = SessionLocal()
    try:
        inventory = db.query(Inventory).filter(Inventory.product_id == product_id).first()
        if not inventory:
            raise HTTPException(status_code=404, detail="Product inventory not found")
        
        product = db.query(Product).filter(Product.id == product_id).first()
        
        return {
            "product_id": product_id,
            "product_name": product.name if product else "Unknown",
            "total_quantity": inventory.quantity,
            "reserved_quantity": inventory.reserved_quantity,
            "available_quantity": get_available_quantity(inventory),
            "warehouse_location": inventory.warehouse_location,
            "updated_at": inventory.updated_at
        }
    finally:
        db.close()

@app.post("/inventory/reserve", response_model=ReservationResponse)
async def reserve_inventory(reservation: ReservationRequest):
    """Reserve inventory for an order"""
    db = SessionLocal()
    try:
        inventory = db.query(Inventory).filter(Inventory.product_id == reservation.product_id).first()
        if not inventory:
            raise HTTPException(status_code=404, detail="Product not found")
        
        available = get_available_quantity(inventory)
        
        if reservation.quantity > available:
            return ReservationResponse(
                success=False,
                product_id=reservation.product_id,
                reserved_quantity=0,
                available_quantity=available,
                message=f"Insufficient inventory. Available: {available}, Requested: {reservation.quantity}"
            )
        
        # Reserve inventory
        inventory.reserved_quantity += reservation.quantity
        db.commit()
        
        new_available = get_available_quantity(inventory)
        
        # Check for low stock
        await check_low_stock(reservation.product_id, new_available)
        
        # Publish event
        await publish_inventory_event("inventory_reserved", {
            "product_id": reservation.product_id,
            "order_id": reservation.order_id,
            "reserved_quantity": reservation.quantity,
            "available_quantity": new_available
        })
        
        return ReservationResponse(
            success=True,
            product_id=reservation.product_id,
            reserved_quantity=reservation.quantity,
            available_quantity=new_available,
            message="Inventory reserved successfully"
        )
    finally:
        db.close()

@app.post("/inventory/release")
async def release_inventory(reservation: ReservationRequest):
    """Release reserved inventory"""
    db = SessionLocal()
    try:
        inventory = db.query(Inventory).filter(Inventory.product_id == reservation.product_id).first()
        if not inventory:
            raise HTTPException(status_code=404, detail="Product not found")
        
        if inventory.reserved_quantity < reservation.quantity:
            raise HTTPException(
                status_code=400, 
                detail=f"Cannot release {reservation.quantity}. Only {inventory.reserved_quantity} reserved."
            )
        
        inventory.reserved_quantity -= reservation.quantity
        db.commit()
        
        # Publish event
        await publish_inventory_event("inventory_released", {
            "product_id": reservation.product_id,
            "order_id": reservation.order_id,
            "released_quantity": reservation.quantity,
            "available_quantity": get_available_quantity(inventory)
        })
        
        return {"success": True, "message": "Inventory released"}
    finally:
        db.close()

@app.post("/inventory/{product_id}/adjust")
async def adjust_inventory(product_id: int, update: InventoryUpdate):
    """Adjust inventory quantity (for restocking or corrections)"""
    db = SessionLocal()
    try:
        inventory = db.query(Inventory).filter(Inventory.product_id == product_id).first()
        if not inventory:
            raise HTTPException(status_code=404, detail="Product not found")
        
        old_quantity = inventory.quantity
        inventory.quantity = update.quantity
        db.commit()
        
        # Publish event
        await publish_inventory_event("inventory_adjusted", {
            "product_id": product_id,
            "old_quantity": old_quantity,
            "new_quantity": update.quantity,
            "reason": update.reason
        })
        
        # Check for low stock
        await check_low_stock(product_id, update.quantity)
        
        return {
            "success": True,
            "product_id": product_id,
            "old_quantity": old_quantity,
            "new_quantity": update.quantity
        }
    finally:
        db.close()

@app.get("/inventory/low-stock")
async def get_low_stock_products():
    """Get all products with low stock"""
    db = SessionLocal()
    try:
        low_stock_items = []
        inventories = db.query(Inventory).all()
        
        for inv in inventories:
            available = get_available_quantity(inv)
            if available <= LOW_STOCK_THRESHOLD:
                product = db.query(Product).filter(Product.id == inv.product_id).first()
                low_stock_items.append({
                    "product_id": inv.product_id,
                    "product_name": product.name if product else "Unknown",
                    "available_quantity": available,
                    "threshold": LOW_STOCK_THRESHOLD
                })
        
        return {"low_stock_items": low_stock_items, "threshold": LOW_STOCK_THRESHOLD}
    finally:
        db.close()

@app.on_event("startup")
async def startup_event():
    global redis_client, kafka_producer
    
    try:
        redis_client = redis.from_url(REDIS_URL)
        logger.info("Connected to Redis")
    except Exception as e:
        logger.warning(f"Failed to connect to Redis: {e}")
    
    try:
        kafka_producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        logger.info("Kafka producer initialized")
    except NoBrokersAvailable:
        logger.warning("Kafka not available at startup")
    
    # Start Kafka consumer
    asyncio.create_task(consume_order_events())
    logger.info("Inventory service started")

@app.on_event("shutdown")
async def shutdown_event():
    if kafka_producer:
        kafka_producer.close()
    if redis_client:
        await redis_client.close()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)
