
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from confluent_kafka import Consumer
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

consumer = Consumer({
    "bootstrap.servers": "127.0.0.1:9092",
    "group.id": "realtime",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe(["shop_events"])

received = 0
unique = 0
empty_polls = 0

try:
    with psycopg.connect(
        host="127.0.0.1",
        port=5433,
        dbname="shop_analytics",
        user="shop_user",
        password=os.environ["POSTGRES_PASSWORD"]
    ) as conn:

        while received < 4:
            message = consumer.poll(5)

            if message is None:
                empty_polls += 1
                if empty_polls >= 6:
                    raise TimeoutError("Не удалось получить 4 сообщения")
                continue

            if message.error():
                raise RuntimeError(str(message.error()))

            empty_polls = 0
            event = json.loads(message.value().decode("utf-8"))

            event_date = datetime.fromisoformat(
                event["event_time"].replace("Z", "+00:00")
            ).astimezone(timezone.utc).date()

            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO processed_events
                    (event_id, event_type, event_time,
                     received_at, user_id, product_id)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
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

                is_new = cursor.fetchone() is not None

                if is_new:
                    cursor.execute(
                        """
                        INSERT INTO realtime_metrics
                        (event_date, event_type, event_count)
                        VALUES (%s, %s, 1)
                        ON CONFLICT (event_date, event_type)
                        DO UPDATE SET
                        event_count = realtime_metrics.event_count
                                      + EXCLUDED.event_count
                        """,
                        (event_date, event["event_type"])
                    )

            conn.commit()
            consumer.commit(message=message, asynchronous=False)

            received += 1
            if is_new:
                unique += 1

            status = "Новое" if is_new else "Повтор"
            print(f"{status}: event_id={event['event_id']}")

finally:
    consumer.close()

print(f"Получено сообщений: {received}")
print(f"Новых уникальных событий: {unique}")