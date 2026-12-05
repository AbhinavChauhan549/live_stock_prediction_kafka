
import os
from dotenv import load_dotenv

load_dotenv()

FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY")

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "stock-trades"
)

STOCK_SYMBOLS = [
    symbol.strip()
    for symbol in os.getenv(
        "STOCK_SYMBOLS",
        "AAPL,MSFT,NVDA"
    ).split(",")
    if symbol.strip()
]

if not FINNHUB_API_KEY:
    raise ValueError(
        "FINNHUB_API_KEY is missing in .env"
    )
