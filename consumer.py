
import json

from confluent_kafka import Consumer, KafkaError

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC
)

from database import (
    initialize_database,
    insert_trade
)


# =====================================
# INITIALIZE DATABASE
# =====================================

initialize_database()


# =====================================
# KAFKA CONSUMER CONFIGURATION
# =====================================

consumer = Consumer({

    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,

    "group.id": "stock-market-consumer-group",

    "auto.offset.reset": "earliest",

    "enable.auto.commit": False

})


# =====================================
# SUBSCRIBE TO TOPIC
# =====================================

consumer.subscribe([KAFKA_TOPIC])

print("Stock Market Consumer Started")

print("Waiting for stock events...\n")


# =====================================
# CONSUME MESSAGES
# =====================================

try:

    while True:

        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():

            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue

            print("Kafka error:", msg.error())

            continue

        try:

            data = json.loads(
                msg.value().decode("utf-8")
            )

            # Save to SQLite
            insert_trade(data)

            # Commit only after successful insertion
            consumer.commit(
                message=msg,
                asynchronous=False
            )

            print(
                f"Stored | {data['symbol']} | "
                f"Price: {data['price']} | "
                f"Volume: {data['volume']}"
            )

        except Exception as e:

            print("Processing error:", e)

except KeyboardInterrupt:

    print("Stopping consumer...")

finally:

    consumer.close()
