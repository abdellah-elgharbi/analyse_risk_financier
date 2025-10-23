# -*- coding: utf-8 -*-
from kafka import KafkaProducer
import yfinance as yf
import json
import time

# ===============================
# ⚙️ CONFIGURATION
# ===============================
symbols = [
    "AAPL", "MSFT", "TSLA", "GOOGL", "AMZN",
    "PFE", "T", "VZ", "BABA", "NIO",
    "COIN", "HOOD", "RIVN", "NKLA", "CVNA"
]

# Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# ===============================
# 📤 Fonction d'envoi Kafka
# ===============================
def send_to_kafka(topic, data):
    producer.send(topic, value=data)
    print("📨 Message envoyé dans Kafka :", data)

# ===============================
# 🔄 Récupérer les infos de l'entreprise
# ===============================
def get_company_info(symbol):
    """Récupère les informations fondamentales d'une entreprise"""
    ticker = yf.Ticker(symbol)
    info = ticker.info

    return {
        "shortName": info.get("shortName"),
        "sector": info.get("sector"),
        "industry": info.get("industry"),
        "marketCap": info.get("marketCap"),
        "beta": info.get("beta"),
        "debtToEquity": info.get("debtToEquity"),
        "dividendYield": info.get("dividendYield"),
        "country": info.get("country"),
        "currency": info.get("currency"),
        "exchange": info.get("exchange")
    }

# ===============================
# 🔹 Pré-charger les infos des entreprises
# ===============================
company_infos = {}
for symbol in symbols:
    try:
        company_infos[symbol] = get_company_info(symbol)
    except Exception as e:
        print(f"❌ Erreur lors de la récupération des infos pour {symbol}: {e}")

# ===============================
# 🕐 1️⃣ Envoi de l'historique sur 3 mois
# ===============================
print("📊 Récupération des données historiques sur 3 mois...")

for symbol in symbols:
    try:
        ticker = yf.Ticker(symbol)
        hist = ticker.history(period="3mo", interval="1d")  # ✅ 3 mois au lieu de 1 an
        
        for date, row in hist.iterrows():
            message = {
                "symbol": symbol,
                "timestamp": str(date),
                "open": float(row["Open"]),
                "high": float(row["High"]),
                "low": float(row["Low"]),
                "close": float(row["Close"]),
                "volume": int(row["Volume"]),
                **company_infos.get(symbol, {})
            }
            send_to_kafka("finance-topic", message)
    
    except Exception as e:
        print(f"❌ Erreur lors de l'historique pour {symbol}: {e}")

print("✅ Historique des 3 derniers mois envoyé dans Kafka.")

# ===============================
# 🔁 2️⃣ Streaming en temps réel
# ===============================
print("🔄 Démarrage du streaming en temps réel...")

while True:
    for symbol in symbols:
        try:
            ticker = yf.Ticker(symbol)
            hist = ticker.history(period="1d", interval="1m")  # Données minute
            
            if not hist.empty:
                last_row = hist.iloc[-1]
                message = {
                    "symbol": symbol,
                    "timestamp": str(hist.index[-1]),
                    "open": float(last_row["Open"]),
                    "high": float(last_row["High"]),
                    "low": float(last_row["Low"]),
                    "close": float(last_row["Close"]),
                    "volume": int(last_row["Volume"]),
                    **company_infos.get(symbol, {})
                }
                send_to_kafka("finance-topic", message)
        
        except Exception as e:
            print(f"❌ Erreur pour {symbol} en temps réel: {e}")
    
    print("⏱️ Prochaine collecte dans 60 secondes...")
    time.sleep(60)
