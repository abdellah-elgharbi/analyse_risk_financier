# pip install yfinance kafka-python pandas

import yfinance as yf
from kafka import KafkaProducer
import json
import time

# Configuration Kafka
KAFKA_TOPIC = 'financial-stocks'
KAFKA_BROKER = 'localhost:9092'

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Liste de tickers à récupérer
tickers = [
    "AAPL",   # Apple
    "MSFT",   # Microsoft
    "GOOGL",  # Alphabet (Google)
    "AMZN",   # Amazon
    "META",   # Meta Platforms
    "TSLA",   # Tesla
    "NVDA",   # NVIDIA
    "NFLX",   # Netflix
    "INTC",   # Intel
    "AMD",    # Advanced Micro Devices
    "IBM",    # IBM
    "ORCL",   # Oracle
    "ADBE",   # Adobe
    "CSCO",   # Cisco Systems
    "PYPL",   # PayPal
    "CRM",    # Salesforce
    "UBER",   # Uber

]

def fetch_historical_data(ticker):
    data = yf.download(ticker, period="1y", interval="1d")
    data.reset_index(inplace=True)

    # Sélectionner seulement les colonnes utiles
    data = data[['Date', 'Open', 'High', 'Low', 'Close', 'Adj Close', 'Volume']]

    # Normaliser les noms de colonnes
    data.columns = [str(c).replace(' ', '_').lower() for c in data.columns]

    records = []
    for _, row in data.iterrows():
        record = {}
        for k, v in row.items():
            # convertir en types Python natifs
            if hasattr(v, 'item'):
                record[str(k)] = v.item()
            elif hasattr(v, 'isoformat'):
                record[str(k)] = v.isoformat()
            else:
                record[str(k)] = v
        record['ticker'] = str(ticker)
        records.append(record)
    return records

def send_to_kafka():
    for ticker in tickers:
        records = fetch_historical_data(ticker)
        for record in records:
            try:
                producer.send(KAFKA_TOPIC, value=record)
            except Exception as e:
                print(f"Erreur pour {ticker}: {e}")
            time.sleep(0.05)  # limiter le débit
    producer.flush()

if __name__ == "__main__":
    send_to_kafka()
    print("✅ Yahoo Finance data ingested into Kafka!")
