import sys
import os
import tempfile

# SOLUTION: Créer des fichiers de config PostgreSQL temporaires vides
# pour éviter que psycopg2 lise les fichiers système avec encodage incorrect
temp_dir = tempfile.gettempdir()
pg_service = os.path.join(temp_dir, 'pg_service.conf')
pg_pass = os.path.join(temp_dir, '.pgpass')

# Créer des fichiers vides
open(pg_service, 'w').close()
open(pg_pass, 'w').close()

# Configurer les variables d'environnement
os.environ['PGSYSCONFDIR'] = temp_dir
os.environ['PGSERVICEFILE'] = pg_service
os.environ['PGPASSFILE'] = pg_pass
os.environ['PYTHONIOENCODING'] = 'utf-8'
os.environ['PGCLIENTENCODING'] = 'UTF8'

from kafka import KafkaProducer
import yfinance as yf
import pandas as pd
import json
import time
import psycopg2

# ===============================
# ⚙️ CONFIGURATION
# ===============================
symbols = ["AAPL", "MSFT", "TSLA", "GOOGL", "AMZN"]

# Connexion Kafka
print("🔌 Connexion à Kafka...")
try:
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    print("✅ Kafka connecté")
except Exception as e:
    print(f"❌ Erreur Kafka: {e}")
    sys.exit(1)

# Connexion PostgreSQL
print("🔌 Connexion à PostgreSQL...")
try:
    conn = psycopg2.connect(
        dbname="risk_db",
        user="admin",
        password="admin",
        host="localhost",
        port="5432"
    )
    conn.set_client_encoding('UTF8')
    print("✅ PostgreSQL connecté")
except Exception as e:
    print(f"❌ Erreur PostgreSQL: {e}")
    print("Vérifiez que PostgreSQL est démarré: docker ps")
    sys.exit(1)

cursor = conn.cursor()

# ===============================
# 🧱 Création des tables
# ===============================
print("📋 Création des tables...")
cursor.execute("""
CREATE TABLE IF NOT EXISTS stock_history (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10),
    timestamp TIMESTAMP,
    open DOUBLE PRECISION,
    high DOUBLE PRECISION,
    low DOUBLE PRECISION,
    close DOUBLE PRECISION,
    volume BIGINT
);
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS company_info (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10),
    shortName VARCHAR(255),
    sector VARCHAR(255),
    industry VARCHAR(255),
    marketCap DOUBLE PRECISION,
    beta DOUBLE PRECISION,
    debtToEquity DOUBLE PRECISION,
    dividendYield DOUBLE PRECISION,
    country VARCHAR(100),
    currency VARCHAR(50),
    exchange VARCHAR(50),
    timestamp TIMESTAMP
);
""")
conn.commit()
print("✅ Tables créées/vérifiées")

# ===============================
# 📤 Fonctions
# ===============================
def send_to_kafka(topic, data):
    try:
        producer.send(topic, value=data)
        producer.flush()
        return True
    except Exception as e:
        print(f"❌ Erreur Kafka: {e}")
        return False

def insert_stock_history(data):
    try:
        cursor.execute("""
            INSERT INTO stock_history (symbol, timestamp, open, high, low, close, volume)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (data["symbol"], data["timestamp"], data["open"], data["high"],
              data["low"], data["close"], data["volume"]))
        conn.commit()
        return True
    except Exception as e:
        print(f"❌ Erreur DB: {e}")
        conn.rollback()
        return False

def insert_company_info(data):
    try:
        cursor.execute("""
            INSERT INTO company_info (symbol, shortName, sector, industry, marketCap, beta,
                                      debtToEquity, dividendYield, country, currency, exchange, timestamp)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            data["symbol"], data["shortName"], data["sector"], data["industry"],
            data["marketCap"], data["beta"], data["debtToEquity"], data["dividendYield"],
            data["country"], data["currency"], data["exchange"], data["timestamp"]
        ))
        conn.commit()
        return True
    except Exception as e:
        print(f"❌ Erreur DB: {e}")
        conn.rollback()
        return False

# ===============================
# 🕐 1️⃣ Historique du mois
# ===============================
print("\n📊 Récupération de l'historique du mois...")
total_sent = 0

for symbol in symbols:
    print(f"\n📈 Traitement de {symbol}...")
    try:
        ticker = yf.Ticker(symbol)
        hist = ticker.history(period="1mo", interval="1d")
        
        if hist.empty:
            print(f"⚠️  Pas de données pour {symbol}")
            continue

        count = 0
        for date, row in hist.iterrows():
            message = {
                "symbol": symbol,
                "timestamp": str(date),
                "open": float(row["Open"]),
                "high": float(row["High"]),
                "low": float(row["Low"]),
                "close": float(row["Close"]),
                "volume": int(row["Volume"])
            }

            if send_to_kafka("finance-topic", message) and insert_stock_history(message):
                count += 1
        
        print(f"✅ {symbol}: {count} enregistrements envoyés")
        total_sent += count
        
    except Exception as e:
        print(f"❌ Erreur pour {symbol}: {e}")

print(f"\n✅ Total historique: {total_sent} enregistrements envoyés\n")

# ===============================
# 🔁 2️⃣ Infos entreprise (toutes les heures)
# ===============================
print("🔄 Démarrage de la collecte horaire...")
print("(Appuyez sur Ctrl+C pour arrêter)\n")

try:
    iteration = 1
    while True:
        print(f"\n{'='*50}")
        print(f"🔄 Collecte #{iteration} - {pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"{'='*50}")
        
        success_count = 0
        for symbol in symbols:
            try:
                ticker = yf.Ticker(symbol)
                info = ticker.info

                message = {
                    "symbol": symbol,
                    "shortName": info.get("shortName", "N/A"),
                    "sector": info.get("sector", "N/A"),
                    "industry": info.get("industry", "N/A"),
                    "marketCap": info.get("marketCap"),
                    "beta": info.get("beta"),
                    "debtToEquity": info.get("debtToEquity"),
                    "dividendYield": info.get("dividendYield"),
                    "country": info.get("country", "N/A"),
                    "currency": info.get("currency", "USD"),
                    "exchange": info.get("exchange", "N/A"),
                    "timestamp": str(pd.Timestamp.now())
                }

                if send_to_kafka("finance-topic", message) and insert_company_info(message):
                    print(f"✅ {symbol}: OK")
                    success_count += 1
                else:
                    print(f"⚠️  {symbol}: Échec")
                    
            except Exception as e:
                print(f"❌ {symbol}: {e}")

        print(f"\n📊 Résultat: {success_count}/{len(symbols)} envoyés avec succès")
        print(f"⏱️  Prochaine collecte dans 1 heure...")
        
        iteration += 1
        time.sleep(3600)  # 1 heure
        
except KeyboardInterrupt:
    print("\n\n🛑 Arrêt demandé...")
finally:
    print("🧹 Nettoyage...")
    cursor.close()
    conn.close()
    producer.close()
    print("✅ Connexions fermées. Au revoir!")