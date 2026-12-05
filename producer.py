
import json
import time
import websocket

from datetime import datetime, timezone
from confluent_kafka import Producer

from config import (
    FINNHUB_API_KEY,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    STOCK_SYMBOLS
)


# =====================================
# KAFKA PRODUCER CONFIGURATION
# =====================================

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "client.id": "stock-market-producer",
    "acks": "all",
    "enable.idempotence": True
})


# =====================================
# DELIVERY CALLBACK
# =====================================

def delivery_report(err, msg):

    if err:
        print("Kafka delivery failed:", err)

    else:
        print(
            f"Kafka | {msg.key().decode()} | "
            f"Partition: {msg.partition()}"
        )


# =====================================
# WEBSOCKET CALLBACKS
# =====================================

def on_open(ws):

    print("Connected to Finnhub WebSocket")

    for symbol in STOCK_SYMBOLS:

        subscription = {
            "type": "subscribe",
            "symbol": symbol
        }

        ws.send(json.dumps(subscription))

        print(f"Subscribed to {symbol}")


def on_message(ws, message):

    try:

        response = json.loads(message)

        if response.get("type") != "trade":
            return

        trades = response.get("data", [])

        for trade in trades:

            symbol = trade.get("s")
            price = trade.get("p")
            volume = trade.get("v")
            timestamp = trade.get("t")

            if symbol is None or price is None:
                continue

            event = {
                "symbol": symbol,
                "price": float(price),
                "volume": float(volume or 0),
                "timestamp": int(timestamp),
                "event_time": datetime.fromtimestamp(
                    timestamp / 1000,
                    tz=timezone.utc
                ).isoformat(),
                "ingestion_time": datetime.now(
                    timezone.utc
                ).isoformat()
            }

            # Use symbol as Kafka message key
            producer.produce(
                topic=KAFKA_TOPIC,
                key=symbol.encode("utf-8"),
                value=json.dumps(event).encode("utf-8"),
                callback=delivery_report
            )

            producer.poll(0)

            print("Produced:", event)

    except Exception as e:

        print("Message processing error:", e)


def on_error(ws, error):

    print("WebSocket error:", error)


def on_close(ws, close_status_code, close_msg):

    print("WebSocket connection closed")


# =====================================
# START STREAMING
# =====================================

def start_streaming():

    url = (
        "wss://ws.finnhub.io"
        f"?token={FINNHUB_API_KEY}"
    )

    while True:

        ws = websocket.WebSocketApp(
            url,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close
        )

        try:

            ws.run_forever(
                ping_interval=20,
                ping_timeout=10
            )

        except KeyboardInterrupt:

            break

        except Exception as e:

            print("Connection error:", e)

        finally:

            producer.flush()

        print("Reconnecting in 5 seconds...")
        time.sleep(5)


if __name__ == "__main__":

    try:

        start_streaming()

    except KeyboardInterrupt:

        print("Stopping producer...")

    finally:

        producer.flush()
