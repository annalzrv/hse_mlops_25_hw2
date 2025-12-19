"""
Score Consumer Service
Читает результаты скоринга из Kafka топика 'scoring'
и сохраняет их в PostgreSQL таблицу 'scoring_results'
"""

import os
import json
import logging
import time
import psycopg2
from psycopg2.extras import execute_values
from confluent_kafka import Consumer, KafkaError

# ═══════════════════════════════════════════════════════════════
# НАСТРОЙКА ЛОГИРОВАНИЯ
# ═══════════════════════════════════════════════════════════════
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
# КОНФИГУРАЦИЯ ИЗ ПЕРЕМЕННЫХ ОКРУЖЕНИЯ
# ═══════════════════════════════════════════════════════════════
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCORING_TOPIC = os.getenv("KAFKA_SCORING_TOPIC", "scoring")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_USER = os.getenv("POSTGRES_USER", "mlops")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "mlops123")
POSTGRES_DB = os.getenv("POSTGRES_DB", "fraud_detection")


def get_postgres_connection():
    """Создать подключение к PostgreSQL"""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        database=POSTGRES_DB
    )


def insert_scoring_result(conn, transaction_id: str, score: float, fraud_flag: int):
    """
    Вставить результат скоринга в PostgreSQL
    Используем ON CONFLICT для обработки дубликатов
    """
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO scoring_results (transaction_id, score, fraud_flag)
            VALUES (%s, %s, %s)
            ON CONFLICT (transaction_id) DO UPDATE SET
                score = EXCLUDED.score,
                fraud_flag = EXCLUDED.fraud_flag
        """, (transaction_id, score, fraud_flag))
    conn.commit()


def process_message(msg_value: str, conn) -> bool:
    """
    Обработать сообщение из Kafka
    Формат: [{"score": 0.123, "fraud_flag": 0, "transaction_id": "uuid-..."}]
    """
    try:
        # Парсим JSON (это список записей)
        records = json.loads(msg_value)
        
        # Если это список — обрабатываем каждую запись
        if isinstance(records, list):
            for record in records:
                transaction_id = record.get('transaction_id')
                score = record.get('score')
                fraud_flag = record.get('fraud_flag')
                
                if transaction_id and score is not None and fraud_flag is not None:
                    insert_scoring_result(conn, transaction_id, score, fraud_flag)
                    logger.debug(f"Saved: {transaction_id}, score={score}, fraud={fraud_flag}")
        else:
            # Если это одна запись
            transaction_id = records.get('transaction_id')
            score = records.get('score')
            fraud_flag = records.get('fraud_flag')
            
            if transaction_id and score is not None and fraud_flag is not None:
                insert_scoring_result(conn, transaction_id, score, fraud_flag)
                logger.debug(f"Saved: {transaction_id}, score={score}, fraud={fraud_flag}")
        
        return True
        
    except json.JSONDecodeError as e:
        logger.error(f"JSON decode error: {e}")
        return False
    except Exception as e:
        logger.error(f"Error processing message: {e}")
        return False


def main():
    """Главная функция — бесконечный цикл чтения из Kafka"""
    
    logger.info("Starting Score Consumer Service...")
    logger.info(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}, Topic: {SCORING_TOPIC}")
    logger.info(f"PostgreSQL: {POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}")
    
    # Ждём пока PostgreSQL станет доступен
    logger.info("Waiting for PostgreSQL connection...")
    conn = None
    for attempt in range(30):
        try:
            conn = get_postgres_connection()
            logger.info("PostgreSQL connection established!")
            break
        except Exception as e:
            logger.warning(f"PostgreSQL not ready (attempt {attempt + 1}/30): {e}")
            time.sleep(2)
    
    if conn is None:
        logger.error("Failed to connect to PostgreSQL after 30 attempts")
        return
    
    # Настройка Kafka Consumer
    consumer_config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'score-consumer-group',
        'auto.offset.reset': 'earliest',  # Читаем с начала если нет сохранённой позиции
        'enable.auto.commit': True,
        'auto.commit.interval.ms': 5000
    }
    
    consumer = Consumer(consumer_config)
    consumer.subscribe([SCORING_TOPIC])
    
    logger.info(f"Subscribed to topic: {SCORING_TOPIC}")
    logger.info("Waiting for messages...")
    
    messages_processed = 0
    
    try:
        while True:
            # Опрашиваем Kafka на наличие новых сообщений
            msg = consumer.poll(1.0)
            
            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # Достигнут конец партиции — это нормально
                    continue
                logger.error(f"Kafka error: {msg.error()}")
                continue
            
            # Обрабатываем сообщение
            msg_value = msg.value().decode('utf-8')
            
            if process_message(msg_value, conn):
                messages_processed += 1
                if messages_processed % 100 == 0:
                    logger.info(f"Processed {messages_processed} messages")
    
    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        consumer.close()
        if conn:
            conn.close()
        logger.info(f"Total messages processed: {messages_processed}")


if __name__ == "__main__":
    main()

