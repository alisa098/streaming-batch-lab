import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv

project_dir = Path(__file__).resolve().parent.parent
load_dotenv(project_dir / ".env")

with psycopg.connect(
    host="127.0.0.1",
    port=5433,
    dbname="shop_analytics",
    user="shop_user",
    password=os.environ["POSTGRES_PASSWORD"]
) as conn:
    result = conn.execute("""
        WITH unique_events AS (
            SELECT DISTINCT ON (event_id)
                event_id,
                event_type,
                (event_time AT TIME ZONE 'UTC')::date AS event_date
            FROM raw_events
            ORDER BY event_id, delivery_id
        )
        INSERT INTO daily_metrics (event_date, event_type, event_count)
        SELECT
            event_date,
            event_type,
            COUNT(*)
        FROM unique_events
        GROUP BY event_date, event_type
        ON CONFLICT (event_date, event_type)
        DO UPDATE SET event_count = EXCLUDED.event_count;
    """)

    print(f"Записано или обновлено строк: {result.rowcount}")
