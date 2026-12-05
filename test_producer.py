
import json
import time
import random

from datetime import datetime, timezone
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092"
})

topic = "stock-trades"

symbols = ["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL"]

prices = {
    "AAPL": 278.50,
    "MSFT": 482.10,
    "NVDA": 180.25,
    "AMZN": 225.40,
    "GOOGL": 315.20
}

print("Starting simulated stock data...\n")

try:

    while True:

        symbol = random.choice(symbols)

        prices[symbol] += random.uniform(-1, 1)

        now = datetime.now(timezone.utc)

        event = {
            "symbol": symbol,
            "price": round(prices[symbol], 2),
            "volume": random.randint(10, 1000),
            "timestamp": int(now.timestamp() * 1000),
            "event_time": now.isoformat(),
            "ingestion_time": now.isoformat()
        }

        producer.produce(
            topic=topic,
            key=symbol.encode("utf-8"),
            value=json.dumps(event).encode("utf-8")
        )

        producer.poll(0)

        print("Published:", event)

        time.sleep(1)

except KeyboardInterrupt:

    print("\nStopping simulated producer...")

finally:

    producer.flush()
