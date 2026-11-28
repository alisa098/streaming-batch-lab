
import json
import os
from pathlib import Path

import psycopg
from confluent_kafka import Consumer
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

consumer = Consumer({
    "bootstrap.servers": "127.0.0.1:9092",
    "group.id": "raw_archive",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe(["shop_events"])

saved = 0
idle_count = 0

try:
    with psycopg.connect(
        host="127.0.0.1",
        port=5433,
        dbname="shop_analytics",
        user="shop_user",
        password=os.environ["POSTGRES_PASSWORD"]
    ) as conn:
        while saved < 4:
            message = consumer.poll(5)

            if message is None:
                idle_count += 1
                if idle_count >= 6:
                    raise TimeoutError("Не удалось получить 4 сообщения")
                continue

            if message.error():
                raise RuntimeError(str(message.error()))

            idle_count = 0
            event = json.loads(message.value().decode("utf-8"))

            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO raw_events
                    (event_id, event_type, event_time,
                     received_at, user_id, product_id)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (
                        event["event_id"],
                        event["event_type"],
                        event["event_time"],
                        event["received_at"],
                        event["user_id"],
                        event["product_id"]
                    )
                )

            conn.commit()
            consumer.commit(message=message, asynchronous=False)

            saved += 1
            print(f"Сохранено событие {event['event_id']}")

finally:
    consumer.close()

print(f"Всего сохранено: {saved}")
