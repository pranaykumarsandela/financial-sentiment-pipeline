import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

BROKER = "localhost:19092"
TOPIC = "market-news-v2"
TICKERS = ["AAPL", "MSFT", "TSLA", "NVDA", "AMZN"]

# Some mock data to simulate financial news headlines
MOCK_HEADLINES = [
    "Company misses Q3 targets, stock plummets.",
    "New product launch receives mixed reviews.",
    "CEO announces sudden departure.",
    "Strong quarterly earnings beat forecasts.",
    "Analysts upgrade stock to strong buy.",
    "Supply chain issues cause delays in production.",
    "Regulatory probe launched into accounting practices.",
    "Merger talks break down after weeks of negotiation.",
    "Dividend increased by 15% following record year.",
]

def generate_news():
    ticker = random.choice(TICKERS)
    
    # Intentionally skewing to generate "Earnings beat" phrase for specific testing
    if random.random() < 0.2:
        headline = "Earnings beat estimates for the quarter."
    else:
        headline = random.choice(MOCK_HEADLINES)
        
    return {
        "ticker": ticker,
        "text": headline,
        "timestamp": datetime.utcnow().isoformat()
    }

def main():
    print(f"Connecting to Kafka broker at {BROKER}...")
    producer = KafkaProducer(
        bootstrap_servers=[BROKER],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )
    print(f"Connected! Publishing to topic '{TOPIC}'...")

    try:
        while True:
            news_event = generate_news()
            producer.send(TOPIC, value=news_event)
            print(f"Produced: {news_event}")
            time.sleep(random.uniform(0.5, 2.0))
    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
