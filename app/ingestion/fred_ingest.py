# producer_macro.py
from kafka import KafkaProducer
from fredapi import Fred
import json
import time
from datetime import datetime

# Clé API FRED
API_KEY = "c4b9e1e6623d8e12a48b88fd99556dfa"
fred = Fred(api_key=API_KEY)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Indicateurs macroéconomiques et de marché
indicators = {
    # Indicateurs macroéconomiques
    "GDP": "PIB (Produit Intérieur Brut)",
    "CPIAUCSL": "Indice des prix à la consommation (Inflation)",
    "UNRATE": "Taux de chômage",
    "FEDFUNDS": "Taux directeur de la FED",
    "M2SL": "Masse monétaire M2",
    "PCEPI": "Indice des prix PCE",
    "UMCSENT": "Indice de confiance des consommateurs",
    
    # Indicateurs du marché financier
    "DGS10": "Rendement obligation du Trésor 10 ans",
    "DGS2": "Rendement obligation du Trésor 2 ans",
    "DEXUSEU": "Taux de change USD/EUR",
    "DCOILWTICO": "Prix du pétrole WTI",
    "GOLDAMGBD228NLBM": "Prix de l'or",
    
    # Indicateurs du marché immobilier
    "MORTGAGE30US": "Taux hypothécaire 30 ans",
    "CSUSHPISA": "Indice Case-Shiller des prix immobiliers",
    
    # Indicateurs de production et commerce
    "INDPRO": "Production industrielle",
    "RETAILSALES": "Ventes au détail",
    "HOUST": "Mises en chantier de logements",
    
    # Indicateurs du marché du travail
    "PAYEMS": "Emplois non agricoles",
    "ICSA": "Demandes initiales d'allocations chômage"
}

def fetch_macro_data():
    """Récupère les dernières données pour tous les indicateurs"""
    data = {}
    errors = []
    
    for code, name in indicators.items():
        try:
            series = fred.get_series_latest_release(code)
            if len(series) > 0:
                last_value = series.iloc[-1]
                last_date = series.index[-1]
                
                data[code] = {
                    "name": name,
                    "value": float(last_value),
                    "date": str(last_date.date())
                }
                print(f"✅ {code}: {last_value} ({last_date.date()})")
            else:
                print(f"⚠️  {code}: Aucune donnée disponible")
        except Exception as e:
            error_msg = f"❌ Erreur {code}: {str(e)}"
            errors.append(error_msg)
            print(error_msg)
    
    return data, errors

def send_macro_data():
    """Envoie les données macro vers Kafka"""
    print(f"\n{'='*60}")
    print(f"🔄 Récupération des données - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'='*60}\n")
    
    macro_data, errors = fetch_macro_data()
    
    sent_count = 0
    for code, content in macro_data.items():
        msg = {
            "indicator": code,
            "name": content["name"],
            "value": content["value"],
            "data_date": content["date"],
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "category": categorize_indicator(code)
        }
        
        try:
            producer.send("macro_data", value=msg)
            producer.flush()
            print(f"📤 Envoyé: {code} = {content['value']}")
            sent_count += 1
        except Exception as e:
            print(f"❌ Erreur d'envoi {code}: {str(e)}")
        
        time.sleep(0.5)
    
    print(f"\n{'='*60}")
    print(f"✅ {sent_count}/{len(indicators)} indicateurs envoyés")
    if errors:
        print(f"⚠️  {len(errors)} erreurs rencontrées")
    print(f"{'='*60}\n")

def categorize_indicator(code):
    """Catégorise l'indicateur pour faciliter le traitement"""
    categories = {
        "macro": ["GDP", "CPIAUCSL", "UNRATE", "FEDFUNDS", "M2SL", "PCEPI", "UMCSENT"],
        "marche_financier": ["DGS10", "DGS2", "DEXUSEU", "DCOILWTICO", "GOLDAMGBD228NLBM"],
        "immobilier": ["MORTGAGE30US", "CSUSHPISA", "HOUST"],
        "production": ["INDPRO", "RETAILSALES"],
        "emploi": ["PAYEMS", "ICSA"]
    }
    
    for category, codes in categories.items():
        if code in codes:
            return category
    return "autre"

if __name__ == "__main__":
    print("🚀 Démarrage du producteur de données macroéconomiques")
    print(f"📊 {len(indicators)} indicateurs configurés\n")
    
    try:
        while True:
            send_macro_data()
            print(f"⏰ Prochaine mise à jour dans 1 heure...")
            time.sleep(3600)  # Mise à jour toutes les heures
    except KeyboardInterrupt:
        print("\n\n🛑 Arrêt du producteur...")
        producer.close()
        print("✅ Producteur arrêté proprement")
    except Exception as e:
        print(f"\n❌ Erreur fatale: {str(e)}")
        producer.close()