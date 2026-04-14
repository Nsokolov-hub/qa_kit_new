import os
import json
import time
import logging
from datetime import datetime
from sqlalchemy import create_engine, Column, Integer, String, DateTime, func, Text
from sqlalchemy.orm import sessionmaker, declarative_base, Session
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://qa:qa@postgres:5432/qa_kit")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
POLL_INTERVAL_MS = int(os.getenv("POLL_INTERVAL_MS", "1000"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))

# Database setup
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()

# Outbox Event Model
class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    
    id = Column(Integer, primary_key=True, index=True)
    event_type = Column(String(100), nullable=False, index=True)
    payload = Column(Text, nullable=False)
    topic = Column(String(200), nullable=False)
    partition_key = Column(String(200))
    status = Column(String(50), nullable=False, default="pending")
    retry_count = Column(Integer, default=0)
    max_retries = Column(Integer, default=3)
    error_message = Column(Text)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    published_at = Column(DateTime(timezone=True))

# Create tables
Base.metadata.create_all(bind=engine)

# Kafka producer
kafka_producer = None

def get_pending_events(session: Session, batch_size: int) -> list:
    """Get pending outbox events"""
    return session.query(OutboxEvent).filter(
        OutboxEvent.status == "pending",
        OutboxEvent.retry_count < OutboxEvent.max_retries
    ).order_by(OutboxEvent.created_at).limit(batch_size).all()

def publish_event(event: OutboxEvent) -> bool:
    """Publish event to Kafka"""
    global kafka_producer
    
    try:
        if kafka_producer is None:
            kafka_producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(json.loads(v)).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None
            )
        
        payload = json.loads(event.payload)
        key = event.partition_key.encode("utf-8") if event.partition_key else None
        
        future = kafka_producer.send(
            event.topic,
            value=payload,
            key=key
        )
        
        # Wait for confirmation
        future.get(timeout=10)
        
        return True
        
    except Exception as e:
        logger.error(f"Failed to publish event {event.id}: {e}")
        return False

def process_outbox():
    """Main loop to process outbox events"""
    session = SessionLocal()
    
    try:
        events = get_pending_events(session, BATCH_SIZE)
        
        if not events:
            time.sleep(POLL_INTERVAL_MS / 1000)
            return
        
        logger.info(f"Processing {len(events)} outbox events")
        
        for event in events:
            success = publish_event(event)
            
            if success:
                event.status = "published"
                event.published_at = datetime.utcnow()
                logger.info(f"Published event {event.id} to {event.topic}")
            else:
                event.retry_count += 1
                event.error_message = "Publish failed"
                
                if event.retry_count >= event.max_retries:
                    event.status = "failed"
                    logger.error(f"Event {event.id} failed after {event.retry_count} retries")
                else:
                    logger.warning(f"Event {event.id} retry {event.retry_count}/{event.max_retries}")
        
        session.commit()
        
    except Exception as e:
        logger.error(f"Error processing outbox: {e}")
        session.rollback()
    finally:
        session.close()

def main():
    logger.info("Starting Outbox Worker...")
    logger.info(f"Database: {DATABASE_URL}")
    logger.info(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"Poll interval: {POLL_INTERVAL_MS}ms, Batch size: {BATCH_SIZE}")
    
    while True:
        try:
            process_outbox()
        except NoBrokersAvailable:
            logger.warning("Kafka not available, retrying in 5 seconds...")
            time.sleep(5)
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
            time.sleep(5)

if __name__ == "__main__":
    main()
