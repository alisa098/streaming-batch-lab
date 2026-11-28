
import json
import sys

from pathlib import Path
from confluent_kafka import Producer

TOPIC = "shop_events"
FILE_PATH = Path(__file__).resolve().parent.parent / (
    sys.argv[1] if len(sys.argv) > 1 else "events.jsonl"
)

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "acks": "all"
})

delivered = []
errors = []

def delivery_report(error, message):
    if error is not None:
        errors.append(str(error))
        print(f"Ошибка доставки: {error}")
    else:
        event_id = message.key().decode("utf-8")
        delivered.append(event_id)
        print(f"Доставлено событие {event_id}, offset={message.offset()}")

with open(FILE_PATH, "r", encoding="utf-8") as file:
    for line in file:
        if not line.strip():
            continue

        event = json.loads(line)

        producer.produce(
            topic=TOPIC,
            key=str(event["event_id"]).encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
            callback=delivery_report
        )

remaining = producer.flush(15)

if remaining > 0 or errors:
    raise RuntimeError("Не все события доставлены в Kafka")

print(f"Всего подтверждено: {len(delivered)}")
