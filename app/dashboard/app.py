# -*- coding: utf-8 -*-
import streamlit as st
import pandas as pd
import numpy as np
import mysql.connector
from mysql.connector import Error
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
from datetime import datetime, timedelta
from scipy import stats
import warnings
warnings.filterwarnings('ignore')

# Imports pour ML
try:
    import joblib
    from sklearn.preprocessing import StandardScaler
    import xgboost as xgb
    import lightgbm as lgb
    from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
    ML_AVAILABLE = True
except ImportError:
    ML_AVAILABLE = False
    st.warning("⚠️ Certaines bibliothèques ML ne sont pas installées. La prédiction sera désactivée.")

# Imports pour les APIs
import requests
import json
from datetime import datetime, timedelta

# ===============================
# 🎨 Configuration de la page
# ===============================
st.set_page_config(
    page_title="Analyse de Risque Financier - Dashboard Avancé avec ML",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# CSS personnalisé
st.markdown("""
<style>
    .main-header {
        font-size: 3rem;
        font-weight: bold;
        background: linear-gradient(90deg, #00C9A7 0%, #845EC2 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        text-align: center;
        padding: 1rem 0;
    }
    .buy-signal {
        background: linear-gradient(135deg, #00C851 0%, #007E33 100%);
        color: white;
        padding: 1.5rem;
        border-radius: 10px;
        font-size: 1.5rem;
        font-weight: bold;
        text-align: center;
    }
    .sell-signal {
        background: linear-gradient(135deg, #ff4444 0%, #CC0000 100%);
        color: white;
        padding: 1.5rem;
        border-radius: 10px;
        font-size: 1.5rem;
        font-weight: bold;
        text-align: center;
    }
    .confidence-high {
        color: #00C851;
        font-weight: bold;
        font-size: 1.2rem;
    }
    .confidence-medium {
        color: #ffaa00;
        font-weight: bold;
        font-size: 1.2rem;
    }
    .confidence-low {
        color: #ff4444;
        font-weight: bold;
        font-size: 1.2rem;
    }
</style>
""", unsafe_allow_html=True)

# ===============================
# 🔌 Connexion MySQL
# ===============================
@st.cache_resource
def get_mysql_pool():
    try:
        pool = mysql.connector.pooling.MySQLConnectionPool(
            pool_name="risk_pool",
            pool_size=5,
            pool_reset_session=True,
            host="localhost",
            port=3306,
            database="risk_db",
            user="root",
            password="",
            charset='utf8mb4',
            collation='utf8mb4_unicode_ci'
        )
        return pool
    except Error as e:
        st.error(f"❌ Erreur de création du pool MySQL: {e}")
        return None

def get_mysql_connection():
    pool = get_mysql_pool()
    if pool is None:
        return None
    try:
        return pool.get_connection()
    except Error as e:
        st.error(f"❌ Erreur lors de la récupération de connexion: {e}")
        return None

# ===============================
# 📊 Fonctions de récupération de données
# ===============================
@st.cache_data(ttl=30)
def load_stock_data(symbol=None, limit=2000):
    conn = get_mysql_connection()
    if conn is None:
        return pd.DataFrame()
    
    try:
        if symbol:
            query = f"SELECT * FROM stock_history WHERE symbol = '{symbol}' ORDER BY timestamp DESC LIMIT {limit}"
        else:
            query = f"SELECT * FROM stock_history ORDER BY timestamp DESC LIMIT {limit}"
        df = pd.read_sql(query, conn)
        return df
    except Exception as e:
        st.error(f"Erreur de chargement: {e}")
        return pd.DataFrame()
    finally:
        conn.close()

@st.cache_data(ttl=60)
def get_available_symbols():
    conn = get_mysql_connection()
    if conn is None:
        return []
    
    try:
        query = "SELECT DISTINCT symbol FROM stock_history ORDER BY symbol"
        df = pd.read_sql(query, conn)
        return df['symbol'].tolist()
    except Exception as e:
        st.error(f"Erreur: {e}")
        return []
    finally:
        conn.close()

# ===============================
# 🌍 Fonctions API pour données macroéconomiques
# ===============================

@st.cache_data(ttl=3600)  # Cache pour 1 heure
def get_macro_data_from_apis(country_code='US'):
    """
    Récupère les données macroéconomiques depuis différentes APIs
    
    APIs utilisées:
    - World Bank API (PIB, Inflation, Chômage)
    - FRED API (Federal Reserve Economic Data)
    - Trading Economics (si clé API disponible)
    
    Args:
        country_code: Code pays ISO (US, FR, GB, etc.)
    
    Returns:
        dict avec les indicateurs macroéconomiques
    """
    
    macro_data = {
        'GDP Growth (%)': 2.5,  # Valeurs par défaut
        'Inflation Rate (%)': 3.0,
        'Unemployment Rate (%)': 5.0,
        'Interest Rate (%)': 5.5,
        'Consumer Confidence Index': 100.0,
        'Bankruptcy Rate (%)': 0.5
    }
    
    try:
        # ===== 1. WORLD BANK API (Gratuit, pas de clé requise) =====
        st.info("📡 Récupération des données depuis World Bank API...")
        
        # PIB Growth
        try:
            url_gdp = f"https://api.worldbank.org/v2/country/{country_code}/indicator/NY.GDP.MKTP.KD.ZG?format=json&date=2020:2024&per_page=5"
            response_gdp = requests.get(url_gdp, timeout=10)
            if response_gdp.status_code == 200:
                data = response_gdp.json()
                if len(data) > 1 and data[1]:
                    latest_gdp = [x for x in data[1] if x['value'] is not None]
                    if latest_gdp:
                        macro_data['GDP Growth (%)'] = round(latest_gdp[0]['value'], 2)
                        st.success(f"✅ PIB récupéré: {macro_data['GDP Growth (%)']}%")
        except Exception as e:
            st.warning(f"⚠️ Erreur PIB: {e}")
        
        # Inflation
        try:
            url_inflation = f"https://api.worldbank.org/v2/country/{country_code}/indicator/FP.CPI.TOTL.ZG?format=json&date=2020:2024&per_page=5"
            response_inf = requests.get(url_inflation, timeout=10)
            if response_inf.status_code == 200:
                data = response_inf.json()
                if len(data) > 1 and data[1]:
                    latest_inf = [x for x in data[1] if x['value'] is not None]
                    if latest_inf:
                        macro_data['Inflation Rate (%)'] = round(latest_inf[0]['value'], 2)
                        st.success(f"✅ Inflation récupérée: {macro_data['Inflation Rate (%)']}%")
        except Exception as e:
            st.warning(f"⚠️ Erreur Inflation: {e}")
        
        # Chômage
        try:
            url_unemp = f"https://api.worldbank.org/v2/country/{country_code}/indicator/SL.UEM.TOTL.ZS?format=json&date=2020:2024&per_page=5"
            response_unemp = requests.get(url_unemp, timeout=10)
            if response_unemp.status_code == 200:
                data = response_unemp.json()
                if len(data) > 1 and data[1]:
                    latest_unemp = [x for x in data[1] if x['value'] is not None]
                    if latest_unemp:
                        macro_data['Unemployment Rate (%)'] = round(latest_unemp[0]['value'], 2)
                        st.success(f"✅ Chômage récupéré: {macro_data['Unemployment Rate (%)']}%")
        except Exception as e:
            st.warning(f"⚠️ Erreur Chômage: {e}")
        
        # ===== 2. FRED API (Federal Reserve) - Nécessite clé API =====
        # Pour obtenir une clé gratuite: https://fred.stlouisfed.org/docs/api/api_key.html
        
        fred_api_key = st.secrets.get("c4b9e1e6623d8e12a48b88fd99556dfa", None) if hasattr(st, 'secrets') else None
        
        if fred_api_key:
            st.info("📡 Récupération depuis FRED API...")
            
            try:
                # Taux d'intérêt (Federal Funds Rate)
                url_rate = f"https://api.stlouisfed.org/fred/series/observations?series_id=FEDFUNDS&api_key={fred_api_key}&file_type=json&sort_order=desc&limit=1"
                response_rate = requests.get(url_rate, timeout=10)
                if response_rate.status_code == 200:
                    data = response_rate.json()
                    if 'observations' in data and data['observations']:
                        macro_data['Interest Rate (%)'] = float(data['observations'][0]['value'])
                        st.success(f"✅ Taux d'intérêt récupéré: {macro_data['Interest Rate (%)']}%")
            except Exception as e:
                st.warning(f"⚠️ Erreur Taux d'intérêt: {e}")
            
            try:
                # Consumer Confidence Index
                url_cci = f"https://api.stlouisfed.org/fred/series/observations?series_id=CSCICP03USM665S&api_key={fred_api_key}&file_type=json&sort_order=desc&limit=1"
                response_cci = requests.get(url_cci, timeout=10)
                if response_cci.status_code == 200:
                    data = response_cci.json()
                    if 'observations' in data and data['observations']:
                        macro_data['Consumer Confidence Index'] = float(data['observations'][0]['value'])
                        st.success(f"✅ Confiance consommateurs récupérée: {macro_data['Consumer Confidence Index']}")
            except Exception as e:
                st.warning(f"⚠️ Erreur Confiance consommateurs: {e}")
        else:
            st.info("ℹ️ Clé FRED API non configurée. Utilisation des valeurs par défaut pour taux d'intérêt et confiance consommateurs.")
            st.caption("💡 Pour obtenir des données en temps réel, ajoutez votre clé FRED API dans les secrets Streamlit.")
        
        return macro_data
        
    except Exception as e:
        st.error(f"❌ Erreur globale lors de la récupération des données: {e}")
        return macro_data

@st.cache_data(ttl=3600)
def get_macro_data_alternative():
    """
    Alternative: Utilise des APIs publiques sans clé
    """
    macro_data = {
        'GDP Growth (%)': 2.5,
        'Inflation Rate (%)': 3.0,
        'Unemployment Rate (%)': 5.0,
        'Interest Rate (%)': 5.5,
        'Consumer Confidence Index': 100.0,
        'Bankruptcy Rate (%)': 0.5
    }
    
    try:
        # API alternative: OECD Data
        st.info("📡 Récupération depuis OECD API...")
        
        # PIB Growth pour USA
        url = "https://stats.oecd.org/sdmx-json/data/DP_LIVE/.GDP.../OECD?contentType=csv&detail=code&separator=comma&csv-lang=en"
        response = requests.get(url, timeout=10)
        
        if response.status_code == 200:
            # Parser les données CSV
            lines = response.text.split('\n')
            if len(lines) > 1:
                # Chercher la ligne USA la plus récente
                usa_lines = [l for l in lines if 'USA' in l and 'TOT' in l]
                if usa_lines:
                    latest = usa_lines[-1].split(',')
                    if len(latest) > 6:
                        try:
                            macro_data['GDP Growth (%)'] = float(latest[6])
                            st.success(f"✅ PIB OECD récupéré: {macro_data['GDP Growth (%)']}%")
                        except:
                            pass
        
    except Exception as e:
        st.warning(f"⚠️ API alternative non disponible: {e}")
    
    return macro_data

# ===============================
# 🤖 Fonctions ML pour Prédiction
# ===============================
def create_features(df):
    """Crée les features techniques pour le ML - EXACTEMENT comme dans le notebook"""
    df = df.copy()
    
    # S'assurer que les colonnes capitalisées existent
    if 'open' in df.columns and 'Open Price' not in df.columns:
        df['Open Price'] = df['open']
    if 'close' in df.columns and 'Close Price' not in df.columns:
        df['Close Price'] = df['close']
    if 'high' in df.columns and 'Daily High' not in df.columns:
        df['Daily High'] = df['high']
    if 'low' in df.columns and 'Daily Low' not in df.columns:
        df['Daily Low'] = df['low']
    if 'volume' in df.columns and 'Trading Volume' not in df.columns:
        df['Trading Volume'] = df['volume']
    if 'timestamp' in df.columns and 'Date' not in df.columns:
        df['Date'] = df['timestamp']
    
    # Features de base
    df['Daily_Return'] = df['Close Price'].pct_change()
    df['Price_Range'] = df['Daily High'] - df['Daily Low']
    df['Price_Change'] = df['Close Price'] - df['Open Price']
    
    # Moyennes mobiles
    for window in [5, 10, 20, 50]:
        df[f'MA_{window}'] = df['Close Price'].rolling(window=window).mean()
        df[f'Volume_MA_{window}'] = df['Trading Volume'].rolling(window=window).mean()
    
    # RSI
    delta = df['Close Price'].diff()
    gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
    loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
    rs = gain / loss
    df['RSI'] = 100 - (100 / (1 + rs))
    
    # MACD
    exp1 = df['Close Price'].ewm(span=12, adjust=False).mean()
    exp2 = df['Close Price'].ewm(span=26, adjust=False).mean()
    df['MACD'] = exp1 - exp2
    df['MACD_Signal'] = df['MACD'].ewm(span=9, adjust=False).mean()
    
    # Bollinger Bands
    df['BB_Middle'] = df['Close Price'].rolling(window=20).mean()
    df['BB_Std'] = df['Close Price'].rolling(window=20).std()
    df['BB_Upper'] = df['BB_Middle'] + (df['BB_Std'] * 2)
    df['BB_Lower'] = df['BB_Middle'] - (df['BB_Std'] * 2)
    df['BB_Width'] = df['BB_Upper'] - df['BB_Lower']
    
    # Volatilité
    df['Volatility'] = df['Daily_Return'].rolling(window=20).std()
    
    # ATR (Average True Range)
    high_low = df['Daily High'] - df['Daily Low']
    high_close = np.abs(df['Daily High'] - df['Close Price'].shift())
    low_close = np.abs(df['Daily Low'] - df['Close Price'].shift())
    ranges = pd.concat([high_low, high_close, low_close], axis=1)
    true_range = np.max(ranges, axis=1)
    df['ATR'] = true_range.rolling(14).mean()
    
    # Momentum
    df['Momentum'] = df['Close Price'] - df['Close Price'].shift(10)
    
    # Volume relatif
    df['Volume_Ratio'] = df['Trading Volume'] / df['Volume_MA_20']
    
    # Ratios de prix
    df['High_Low_Ratio'] = df['Daily High'] / df['Daily Low']
    df['Close_Open_Ratio'] = df['Close Price'] / df['Open Price']
    
    return df

def get_ml_features():
    """Retourne la liste des features utilisées par les modèles"""
    return [
        'Daily_Return', 'Price_Range', 'Price_Change',
        'MA_5', 'MA_10', 'MA_20', 'MA_50',
        'Volume_MA_5', 'Volume_MA_10', 'Volume_MA_20', 'Volume_MA_50',
        'RSI', 'MACD', 'MACD_Signal',
        'BB_Middle', 'BB_Upper', 'BB_Lower', 'BB_Width',
        'Volatility', 'ATR', 'Momentum',
        'Volume_Ratio', 'High_Low_Ratio', 'Close_Open_Ratio'
    ]

@st.cache_resource
def load_ml_models():
    """Charge ou initialise les modèles ML"""
    try:
        # Charger les modèles individuels
        models = {
            'XGBoost': joblib.load('models/XGBoost_finance_model.pkl'),
            'LightGBM': joblib.load('models/LightGBM_finance_model.pkl'),
            'RandomForest': joblib.load('models/RandomForest_finance_model.pkl'),
            'GradientBoosting': joblib.load('models/GradientBoosting_finance_model.pkl')
        }
        
        # Charger le scaler - essayer les deux noms possibles
        try:
            scaler = joblib.load('models/scaler_finance (1).pkl')
        except:
            scaler = joblib.load('models/scaler_finance.pkl')
        
        # Charger les features utilisées lors de l'entraînement
        try:
            features_used = joblib.load('models/features_finance (1).pkl')
        except:
            try:
                features_used = joblib.load('models/features_finance.pkl')
            except:
                # Si pas de fichier features, extraire du premier modèle
                features_used = models['XGBoost'].get_booster().feature_names if hasattr(models['XGBoost'], 'get_booster') else None
        
        # Charger le threshold - essayer les deux noms possibles
        try:
            best_threshold = joblib.load('models/best_threshold.pkl')
        except:
            best_threshold = 0.5  # Valeur par défaut si le fichier n'existe pas
        
        st.success("✅ Modèles ML chargés avec succès!")
        st.info(f"📊 Modèles chargés: {', '.join(models.keys())}")
        st.info(f"🎯 Seuil optimal: {best_threshold}")
        
        if features_used:
            st.info(f"🔧 Nombre de features: {len(features_used)}")
        
        return models, scaler, best_threshold, features_used
        
    except FileNotFoundError as e:
        st.error(f"❌ Fichier de modèle introuvable: {e}")
        st.warning("⚠️ Initialisation de nouveaux modèles...")
        # Initialiser de nouveaux modèles
        models = {
            'XGBoost': xgb.XGBClassifier(random_state=42),
            'LightGBM': lgb.LGBMClassifier(random_state=42, verbose=-1),
            'RandomForest': RandomForestClassifier(n_estimators=100, random_state=42),
            'GradientBoosting': GradientBoostingClassifier(random_state=42)
        }
        scaler = StandardScaler()
        best_threshold = 0.5
        features_used = get_ml_features()
        return models, scaler, best_threshold, features_used
    
    except Exception as e:
        st.error(f"❌ Erreur lors du chargement des modèles: {e}")
        st.warning("⚠️ Initialisation de nouveaux modèles...")
        models = {
            'XGBoost': xgb.XGBClassifier(random_state=42),
            'LightGBM': lgb.LGBMClassifier(random_state=42, verbose=-1),
            'RandomForest': RandomForestClassifier(n_estimators=100, random_state=42),
            'GradientBoosting': GradientBoostingClassifier(random_state=42)
        }
        scaler = StandardScaler()
        best_threshold = 0.5
        features_used = get_ml_features()
        return models, scaler, best_threshold, features_used

def predict_market_movement(df_historical, new_data, models, scaler, best_threshold, features_used):
    """
    Prédit le mouvement du marché - EXACTEMENT comme dans le notebook
    
    Args:
        df_historical: DataFrame avec l'historique complet
        new_data: dict avec les nouvelles valeurs (open, close, high, low, volume, timestamp)
        models: dict des modèles ML
        scaler: StandardScaler
        best_threshold: seuil optimal de décision
        features_used: liste des features utilisées lors de l'entraînement
    
    Returns:
        dict avec signal, confiance, probabilité, et détails par modèle
    """
    try:
        # Prendre les 50 derniers jours de l'historique
        historical_df = df_historical.tail(50).copy()
        
        # Créer la nouvelle ligne avec les bonnes colonnes - EXACTEMENT comme le notebook
        new_row = {
            "Open Price": new_data['open'],
            "Close Price": new_data['close'],
            "Daily High": new_data['high'],
            "Daily Low": new_data['low'],
            "Trading Volume": new_data['volume'],
            "Date": new_data['timestamp']
        }
        
        # Ajouter les données macroéconomiques si présentes
        macro_features = [
            'GDP Growth (%)', 'Inflation Rate (%)', 'Unemployment Rate (%)',
            'Interest Rate (%)', 'Consumer Confidence Index', 'Bankruptcy Rate (%)'
        ]
        
        for feat in macro_features:
            if feat in new_data:
                new_row[feat] = new_data[feat]
        
        # Ajouter la nouvelle ligne à la fin
        historical_df = pd.concat([historical_df, pd.DataFrame([new_row])], ignore_index=True)
        
        # Générer les features sur cet historique
        historical_df = create_features(historical_df)
        historical_df = historical_df.fillna(method='ffill').fillna(0)
        
        # Utiliser les features exactes utilisées lors de l'entraînement
        if features_used is not None:
            # Vérifier quelles features sont disponibles
            available_features = [f for f in features_used if f in historical_df.columns]
            missing_features = [f for f in features_used if f not in historical_df.columns]
            
            if missing_features:
                st.warning(f"⚠️ Features manquantes: {', '.join(missing_features[:5])}...")
                st.info(f"✅ Features disponibles: {len(available_features)}/{len(features_used)}")
                
                # Créer des colonnes à zéro pour les features manquantes
                for feat in missing_features:
                    historical_df[feat] = 0
            
            # Utiliser toutes les features dans le bon ordre
            features_to_use = features_used
        else:
            # Fallback sur nos features par défaut
            features_to_use = get_ml_features()
            available_features = [f for f in features_to_use if f in historical_df.columns]
            features_to_use = available_features
        
        # Sélectionner uniquement la dernière ligne pour prédire - [[-1]] garde la forme 2D
        X_new = historical_df[features_to_use].iloc[[-1]]
        
        # Scaler les données
        X_new_scaled = scaler.transform(X_new)
        
        # Prédictions par modèle
        preds_dict = {}
        weights = {'XGBoost': 0.3, 'LightGBM': 0.3, 'RandomForest': 0.2, 'GradientBoosting': 0.2}
        
        for name, model in models.items():
            try:
                # Vérifier si le modèle est entraîné
                if hasattr(model, 'predict_proba') and hasattr(model, 'n_features_in_'):
                    pred_proba = model.predict_proba(X_new_scaled)
                    # Toujours prendre la colonne 1 (probabilité de classe 1 = hausse)
                    preds_dict[name] = pred_proba[:, 1]
                else:
                    # Modèle non entraîné
                    st.warning(f"⚠️ Le modèle {name} n'est pas entraîné. Utilisation d'une valeur neutre.")
                    preds_dict[name] = np.array([0.5])
            except Exception as e:
                st.warning(f"⚠️ Erreur avec le modèle {name}: {e}")
                preds_dict[name] = np.array([0.5])
        
        # Prédiction pondérée - EXACTEMENT comme le notebook
        y_new_prob = sum(preds_dict[name] * weights[name] for name in models.keys())
        y_new_pred = (y_new_prob > best_threshold).astype(int)
        
        # Calcul de la confiance
        confidence = max(y_new_prob[0], 1 - y_new_prob[0]) * 100
        
        # Signal
        signal = "BUY" if y_new_pred[0] == 1 else "SELL"
        
        return {
            'signal': signal,
            'confidence': confidence,
            'probability_up': y_new_prob[0] * 100,
            'probability_down': (1 - y_new_prob[0]) * 100,
            'models_predictions': {name: pred[0] * 100 for name, pred in preds_dict.items()},
            'threshold': best_threshold * 100,
            'raw_probability': y_new_prob[0]
        }
    
    except Exception as e:
        st.error(f"❌ Erreur lors de la prédiction: {e}")
        import traceback
        st.error(f"Détails: {traceback.format_exc()}")
        return None

def train_models_on_data(df_stock, models, scaler):
    """Entraîne les modèles sur les données historiques"""
    try:
        # Créer les features
        df_features = create_features(df_stock.copy())
        df_features = df_features.fillna(method='ffill').fillna(0)
        
        # Créer la target (1 si prix monte le jour suivant, 0 sinon)
        df_features['target'] = (df_features['Close Price'].shift(-1) > df_features['Close Price']).astype(int)
        
        # Supprimer les lignes avec NaN dans la target
        df_features = df_features.dropna(subset=['target'])
        
        # Séparer features et target
        features = get_ml_features()
        
        X = df_features[features]
        y = df_features['target']
        
        # Split train/test
        split_idx = int(len(X) * 0.8)
        X_train, X_test = X[:split_idx], X[split_idx:]
        y_train, y_test = y[:split_idx], y[split_idx:]
        
        # Scaler
        X_train_scaled = scaler.fit_transform(X_train)
        X_test_scaled = scaler.transform(X_test)
        
        # Entraîner chaque modèle
        results = {}
        
        for name, model in models.items():
            st.info(f"⏳ Entraînement de {name}...")
            model.fit(X_train_scaled, y_train)
            
            # Calculer les métriques
            y_pred = model.predict(X_test_scaled)
            from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score
            
            results[name] = {
                'accuracy': accuracy_score(y_test, y_pred),
                'precision': precision_score(y_test, y_pred, zero_division=0),
                'recall': recall_score(y_test, y_pred, zero_division=0),
                'f1': f1_score(y_test, y_pred, zero_division=0)
            }
        
        # Afficher les résultats
        st.success("✅ Modèles entraînés avec succès!")
        
        results_df = pd.DataFrame(results).T
        results_df = results_df.applymap(lambda x: f"{x*100:.2f}%")
        
        st.dataframe(results_df, use_container_width=True)
        
        # Sauvegarder les modèles
        try:
            import os
            os.makedirs('models', exist_ok=True)
            joblib.dump(models, 'models/ensemble_models.pkl')
            joblib.dump(scaler, 'models/scaler_finance.pkl')
            st.info("💾 Modèles sauvegardés dans ./models/")
        except Exception as e:
            st.warning(f"⚠️ Impossible de sauvegarder les modèles: {e}")
        
        # Forcer le rechargement des modèles
        st.cache_resource.clear()
        
        return True
        
    except Exception as e:
        st.error(f"❌ Erreur lors de l'entraînement: {e}")
        import traceback
        st.error(f"Détails: {traceback.format_exc()}")
        return False

# ===============================
# 🎯 Interface Principale
# ===============================
def main():
    # En-tête
    st.markdown('<h1 class="main-header">📊 Dashboard Avancé avec Prédiction ML</h1>', unsafe_allow_html=True)
    st.markdown("### 🚀 Analyse Complète + Intelligence Artificielle pour la Prédiction de Marché")
    st.markdown("---")
    
    # Sidebar
    with st.sidebar:
        st.header("⚙️ Configuration")
        st.markdown("---")
        
        symbols = get_available_symbols()
        if not symbols:
            st.warning("⚠️ Aucune donnée disponible")
            return
        
        selected_symbol = st.selectbox("📈 Sélectionner un titre", symbols, index=0)
        
        st.markdown("---")
        st.subheader("🤖 Mode d'Analyse")
        
        analysis_mode = st.radio(
            "Choisir le mode:",
            ["📊 Analyse Classique", "🤖 Prédiction ML", "🔬 Analyse Complète"],
            index=2
        )
        
        st.markdown("---")
        
        if st.button("🔄 Rafraîchir", use_container_width=True):
            st.cache_data.clear()
            st.rerun()
    
    # Chargement des données
    with st.spinner(f"⏳ Chargement des données pour {selected_symbol}..."):
        df_stock = load_stock_data(selected_symbol, limit=1000)
    
    if df_stock.empty:
        st.warning(f"⚠️ Aucune donnée disponible pour {selected_symbol}")
        return
    
    # Préparation des données
    df_stock = df_stock.sort_values('timestamp')
    
    # Charger les modèles ML (une seule fois pour toute l'application)
    models = None
    scaler = None
    best_threshold = None
    features_used = None
    
    if ML_AVAILABLE and analysis_mode in ["🤖 Prédiction ML", "🔬 Analyse Complète"]:
        with st.spinner("⏳ Chargement des modèles ML..."):
            models, scaler, best_threshold, features_used = load_ml_models()
    
    # ===============================
    # 🤖 SECTION PRÉDICTION ML
    # ===============================
    if analysis_mode in ["🤖 Prédiction ML", "🔬 Analyse Complète"]:
        st.header("🤖 Prédiction de Marché par Intelligence Artificielle")
        
        if not ML_AVAILABLE:
            st.error("❌ Les bibliothèques ML ne sont pas installées. Veuillez installer: xgboost, lightgbm, scikit-learn")
            return
        
        st.markdown("---")
        
        # Interface de saisie pour prédiction
        st.subheader("📝 Saisir les Nouvelles Données pour Prédiction")
        
        # Onglets pour organiser les données
        tab1, tab2 = st.tabs(["📊 Données de Marché", "🌍 Données Macroéconomiques"])
        
        with tab1:
            col1, col2, col3 = st.columns(3)
            
            with col1:
                st.markdown("#### 💰 Prix")
                current_price = df_stock['close'].iloc[-1]
                
                new_open = st.number_input(
                    "Prix d'Ouverture ($)",
                    min_value=0.0,
                    value=float(current_price),
                    step=0.01,
                    help="Prix d'ouverture prévu"
                )
                
                new_close = st.number_input(
                    "Prix de Clôture ($)",
                    min_value=0.0,
                    value=float(current_price * 1.01),
                    step=0.01,
                    help="Prix de clôture prévu"
                )
            
            with col2:
                st.markdown("#### 📊 Fourchette")
                
                new_high = st.number_input(
                    "Plus Haut ($)",
                    min_value=0.0,
                    value=float(max(new_open, new_close) * 1.02),
                    step=0.01,
                    help="Plus haut prévu"
                )
                
                new_low = st.number_input(
                    "Plus Bas ($)",
                    min_value=0.0,
                    value=float(min(new_open, new_close) * 0.98),
                    step=0.01,
                    help="Plus bas prévu"
                )
            
            with col3:
                st.markdown("#### 📈 Volume")
                avg_volume = df_stock['volume'].mean()
                
                new_volume = st.number_input(
                    "Volume de Transaction",
                    min_value=0,
                    value=int(avg_volume),
                    step=1000,
                    help="Volume de transaction prévu"
                )
                
                new_date = st.date_input(
                    "Date",
                    value=datetime.now(),
                    help="Date de prédiction"
                )
        
        with tab2:
            st.markdown("#### 🌍 Indicateurs Macroéconomiques")
            st.info("💡 Ces données sont utilisées par les modèles ML. Laissez les valeurs par défaut si vous ne les connaissez pas.")
            
            col1, col2, col3 = st.columns(3)
            
            with col1:
                gdp_growth = st.number_input(
                    "GDP Growth (%)",
                    min_value=-20.0,
                    max_value=20.0,
                    value=2.5,
                    step=0.1,
                    help="Taux de croissance du PIB"
                )
                
                inflation_rate = st.number_input(
                    "Inflation Rate (%)",
                    min_value=-10.0,
                    max_value=50.0,
                    value=3.0,
                    step=0.1,
                    help="Taux d'inflation"
                )
                
                unemployment_rate = st.number_input(
                    "Unemployment Rate (%)",
                    min_value=0.0,
                    max_value=50.0,
                    value=5.0,
                    step=0.1,
                    help="Taux de chômage"
                )
            
            with col2:
                interest_rate = st.number_input(
                    "Interest Rate (%)",
                    min_value=0.0,
                    max_value=30.0,
                    value=5.5,
                    step=0.1,
                    help="Taux d'intérêt"
                )
                
                consumer_confidence = st.number_input(
                    "Consumer Confidence Index",
                    min_value=0.0,
                    max_value=150.0,
                    value=100.0,
                    step=1.0,
                    help="Indice de confiance des consommateurs"
                )
                
                bankruptcy_rate = st.number_input(
                    "Bankruptcy Rate (%)",
                    min_value=0.0,
                    max_value=10.0,
                    value=0.5,
                    step=0.1,
                    help="Taux de faillite"
                )
            
            with col3:
                st.markdown("**Autres indicateurs (optionnel)**")
                
                use_default_values = st.checkbox(
                    "Utiliser valeurs par défaut pour les autres indicateurs",
                    value=True,
                    help="Les autres indicateurs seront mis à 0 ou des valeurs neutres"
                )
        
        st.markdown("---")
        
        # Bouton de prédiction
        col1, col2, col3 = st.columns([1, 2, 1])
        
        with col2:
            predict_button = st.button(
                "🔮 LANCER LA PRÉDICTION",
                use_container_width=True,
                type="primary"
            )
        
        if predict_button:
            # Préparer les nouvelles données de marché
            new_data = {
                'open': new_open,
                'close': new_close,
                'high': new_high,
                'low': new_low,
                'volume': new_volume,
                'timestamp': str(new_date),
                # Ajouter les données macroéconomiques
                'GDP Growth (%)': gdp_growth,
                'Inflation Rate (%)': inflation_rate,
                'Unemployment Rate (%)': unemployment_rate,
                'Interest Rate (%)': interest_rate,
                'Consumer Confidence Index': consumer_confidence,
                'Bankruptcy Rate (%)': bankruptcy_rate
            }
            
            with st.spinner("🔄 Analyse en cours..."):
                prediction = predict_market_movement(
                    df_stock,
                    new_data,
                    models,
                    scaler,
                    best_threshold,
                    features_used
                )
            
            if prediction:
                st.markdown("---")
                
                # Affichage du signal principal
                if prediction['signal'] == 'BUY':
                    st.markdown(
                        '<div class="buy-signal">🟢 SIGNAL D\'ACHAT - FORTE HAUSSE PRÉVUE 📈</div>',
                        unsafe_allow_html=True
                    )
                else:
                    st.markdown(
                        '<div class="sell-signal">🔴 SIGNAL DE VENTE - FORTE BAISSE PRÉVUE 📉</div>',
                        unsafe_allow_html=True
                    )
                
                st.markdown("<br>", unsafe_allow_html=True)
                
                # Métriques de prédiction
                col1, col2, col3, col4 = st.columns(4)
                
                with col1:
                    conf_class = (
                        'confidence-high' if prediction['confidence'] >= 75
                        else 'confidence-medium' if prediction['confidence'] >= 60
                        else 'confidence-low'
                    )
                    st.markdown(f"### Confiance")
                    st.markdown(
                        f'<div class="{conf_class}">{prediction["confidence"]:.2f}%</div>',
                        unsafe_allow_html=True
                    )
                
                with col2:
                    st.metric(
                        "📈 Probabilité Hausse",
                        f"{prediction['probability_up']:.2f}%",
                        delta=f"{prediction['probability_up'] - 50:.2f}%"
                    )
                
                with col3:
                    st.metric(
                        "📉 Probabilité Baisse",
                        f"{prediction['probability_down']:.2f}%",
                        delta=f"{prediction['probability_down'] - 50:.2f}%"
                    )
                
                with col4:
                    st.metric(
                        "🎯 Seuil Optimal",
                        f"{prediction['threshold']:.2f}%"
                    )
                
                st.markdown("---")
                
                # Détails par modèle
                st.subheader("🤖 Prédictions Individuelles des Modèles")
                
                models_df = pd.DataFrame([
                    {
                        'Modèle': name,
                        'Probabilité Hausse (%)': prob,
                        'Poids': ['30%', '30%', '20%', '20%'][i],
                        'Signal': '🟢 BUY' if prob > 50 else '🔴 SELL'
                    }
                    for i, (name, prob) in enumerate(prediction['models_predictions'].items())
                ])
                
                st.dataframe(
                    models_df.style.background_gradient(
                        subset=['Probabilité Hausse (%)'],
                        cmap='RdYlGn',
                        vmin=0,
                        vmax=100
                    ),
                    use_container_width=True,
                    hide_index=True
                )
                
                # Graphique de prédiction
                fig_pred = go.Figure()
                
                fig_pred.add_trace(go.Bar(
                    x=list(prediction['models_predictions'].keys()),
                    y=list(prediction['models_predictions'].values()),
                    marker_color=[
                        '#00C851' if v > 50 else '#ff4444'
                        for v in prediction['models_predictions'].values()
                    ],
                    text=[f"{v:.1f}%" for v in prediction['models_predictions'].values()],
                    textposition='auto'
                ))
                
                fig_pred.add_hline(
                    y=50,
                    line_dash="dash",
                    line_color="white",
                    annotation_text="Seuil Neutre (50%)"
                )
                
                fig_pred.add_hline(
                    y=prediction['threshold'],
                    line_dash="dot",
                    line_color="yellow",
                    annotation_text=f"Seuil Optimal ({prediction['threshold']:.1f}%)"
                )
                
                fig_pred.update_layout(
                    title='Probabilités de Hausse par Modèle',
                    xaxis_title='Modèle ML',
                    yaxis_title='Probabilité de Hausse (%)',
                    template='plotly_dark',
                    height=400,
                    yaxis_range=[0, 100]
                )
                
                st.plotly_chart(fig_pred, use_container_width=True)
                
                # Interprétation
                st.markdown("---")
                st.subheader("💡 Interprétation de la Prédiction")
                
                if prediction['confidence'] >= 75:
                    st.success(f"""
                    ✅ **Confiance ÉLEVÉE ({prediction['confidence']:.1f}%)**
                    
                    Les modèles sont en fort accord sur ce signal. La prédiction est fiable.
                    
                    **Recommandation:** Signal fort, action recommandée.
                    """)
                elif prediction['confidence'] >= 60:
                    st.warning(f"""
                    ⚠️ **Confiance MOYENNE ({prediction['confidence']:.1f}%)**
                    
                    Les modèles montrent un accord modéré. Prudence conseillée.
                    
                    **Recommandation:** Confirmer avec d'autres indicateurs avant d'agir.
                    """)
                else:
                    st.error(f"""
                    ❌ **Confiance FAIBLE ({prediction['confidence']:.1f}%)**
                    
                    Les modèles sont divisés ou incertains. Signal peu fiable.
                    
                    **Recommandation:** Ne pas agir sur ce signal seul. Attendre de meilleures conditions.
                    """)
        
        st.markdown("---")
    
    # ===============================
    # 📊 SECTION ANALYSE CLASSIQUE
    # ===============================
    if analysis_mode in ["📊 Analyse Classique", "🔬 Analyse Complète"]:
        st.header(f"📈 {selected_symbol} - Analyse Technique")
        
        # Calcul des rendements
        df_stock['returns'] = df_stock['close'].pct_change()
        returns = df_stock['returns'].dropna()
        
        # KPI Principaux
        col1, col2, col3, col4 = st.columns(4)
        
        current_price = df_stock['close'].iloc[-1]
        prev_price = df_stock['close'].iloc[-2] if len(df_stock) > 1 else current_price
        price_change = ((current_price - prev_price) / prev_price) * 100
        
        with col1:
            st.metric("💵 Prix Actuel", f"${current_price:.2f}", delta=f"{price_change:.2f}%")
        
        with col2:
            volatility = returns.std() * np.sqrt(252) * 100
            st.metric("📉 Volatilité (ann.)", f"{volatility:.2f}%")
        
        with col3:
            cumul_return = ((df_stock['close'].iloc[-1] / df_stock['close'].iloc[0]) - 1) * 100
            st.metric("📊 Rendement Total", f"{cumul_return:.2f}%")
        
        with col4:
            avg_volume = df_stock['volume'].mean()
            st.metric("📈 Volume Moyen", f"{avg_volume/1e6:.2f}M")
        
        st.markdown("---")
        
        # Graphique Candlestick
        fig_candle = make_subplots(
            rows=2, cols=1,
            shared_xaxes=True,
            vertical_spacing=0.05,
            row_heights=[0.7, 0.3],
            subplot_titles=('Graphique en Chandelier', 'Volume')
        )
        
        fig_candle.add_trace(
            go.Candlestick(
                x=df_stock['timestamp'],
                open=df_stock['open'],
                high=df_stock['high'],
                low=df_stock['low'],
                close=df_stock['close'],
                name='OHLC'
            ),
            row=1, col=1
        )
        
        # Volume
        colors = ['red' if row['close'] < row['open'] else 'green' 
                  for _, row in df_stock.iterrows()]
        
        fig_candle.add_trace(
            go.Bar(x=df_stock['timestamp'], y=df_stock['volume'], marker_color=colors),
            row=2, col=1
        )
        
        fig_candle.update_layout(
            height=700,
            showlegend=False,
            template='plotly_dark',
            xaxis_rangeslider_visible=False
        )
        
        st.plotly_chart(fig_candle, use_container_width=True)

        st.markdown("---")
        
        # Historique des modèles (uniquement si ML est actif)
        if models is not None:
            st.subheader("📜 Entraînement et Performance des Modèles")
            
            col1, col2 = st.columns(2)
            
            with col1:
                st.markdown("#### 🎯 Statut des Modèles")
                
                model_status = []
                for name, model in models.items():
                    is_trained = hasattr(model, 'n_features_in_')
                    status = "✅ Entraîné" if is_trained else "⚠️ Non entraîné"
                    n_features = getattr(model, 'n_features_in_', 'N/A')
                    
                    model_status.append({
                        'Modèle': name,
                        'Statut': status,
                        'Features': n_features,
                        'Type': type(model).__name__
                    })
                
                status_df = pd.DataFrame(model_status)
                st.dataframe(status_df, use_container_width=True, hide_index=True)
                
                # Bouton pour entraîner les modèles
                if st.button("🔄 Ré-entraîner les Modèles", use_container_width=True):
                    with st.spinner("⏳ Entraînement en cours (cela peut prendre quelques minutes)..."):
                        success = train_models_on_data(df_stock, models, scaler)
                        if success:
                            st.success("✅ Modèles entraînés et sauvegardés!")
                            st.info("🔄 Veuillez rafraîchir la page pour utiliser les nouveaux modèles.")
            
            with col2:
                st.markdown("#### 📊 Informations sur les Données")
                
                # Statistiques sur les données
                data_info = pd.DataFrame({
                    'Métrique': [
                        'Nombre de lignes',
                        'Période couverte',
                        'Données complètes',
                        'Features disponibles'
                    ],
                    'Valeur': [
                        f"{len(df_stock):,}",
                        f"{(df_stock['timestamp'].max() - df_stock['timestamp'].min()).days} jours",
                        f"{(1 - df_stock.isnull().sum().sum() / (len(df_stock) * len(df_stock.columns)))*100:.1f}%",
                        len(get_ml_features())
                    ]
                })
                
                st.dataframe(data_info, use_container_width=True, hide_index=True)
                
                # Afficher les dernières données
                st.markdown("#### 📋 Dernières Entrées")
                last_data = df_stock[['timestamp', 'open', 'close', 'high', 'low', 'volume']].tail(5)
                st.dataframe(
                    last_data.style.format({
                        'open': '${:.2f}',
                        'close': '${:.2f}',
                        'high': '${:.2f}',
                        'low': '${:.2f}',
                        'volume': '{:,.0f}'
                    }),
                    use_container_width=True,
                    hide_index=True
                )
            
            # Importance des features
            st.markdown("---")
            st.subheader("🔍 Importance des Features")
            
            # Feature importance pour un modèle (exemple avec XGBoost)
            try:
                if hasattr(models['XGBoost'], 'feature_importances_'):
                    features = get_ml_features()
                    importances = models['XGBoost'].feature_importances_
                    
                    # Créer un DataFrame et trier
                    feat_imp_df = pd.DataFrame({
                        'Feature': features[:len(importances)],
                        'Importance': importances
                    }).sort_values('Importance', ascending=True).tail(15)
                    
                    fig_importance = go.Figure()
                    
                    fig_importance.add_trace(go.Bar(
                        x=feat_imp_df['Importance'],
                        y=feat_imp_df['Feature'],
                        orientation='h',
                        marker_color='#00C9A7',
                        text=feat_imp_df['Importance'].apply(lambda x: f'{x:.4f}'),
                        textposition='auto'
                    ))
                    
                    fig_importance.update_layout(
                        title='Top 15 Features les Plus Importantes (XGBoost)',
                        xaxis_title='Importance',
                        yaxis_title='Feature',
                        template='plotly_dark',
                        height=500
                    )
                    
                    st.plotly_chart(fig_importance, use_container_width=True)
                    
                    # Explication des features importantes
                    st.info("""
                    **💡 Interprétation des Features:**
                    - **MA_X**: Moyennes mobiles sur X jours (tendance)
                    - **RSI**: Relative Strength Index (surachat/survente)
                    - **MACD**: Moving Average Convergence Divergence (momentum)
                    - **BB_X**: Bollinger Bands (volatilité)
                    - **Volume_MA_X**: Moyennes mobiles du volume
                    - **ATR**: Average True Range (volatilité des prix)
                    - **Momentum**: Force du mouvement des prix
                    """)
                else:
                    st.info("ℹ️ Les modèles doivent être entraînés pour afficher l'importance des features")
                    st.warning("👆 Cliquez sur le bouton 'Ré-entraîner les Modèles' ci-dessus pour entraîner les modèles.")
            except Exception as e:
                st.info("ℹ️ Importance des features non disponible")
                st.caption(f"Détails: {e}")
        
        # Indicateurs techniques supplémentaires
        st.markdown("---")
        st.subheader("📈 Indicateurs Techniques")
        
        # Créer les features pour avoir tous les indicateurs
        df_with_features = create_features(df_stock.copy())
        
        col1, col2 = st.columns(2)
        
        with col1:
            # RSI
            if 'RSI' in df_with_features.columns:
                current_rsi = df_with_features['RSI'].iloc[-1]
                
                st.markdown("#### 📊 RSI (Relative Strength Index)")
                
                fig_rsi = go.Figure()
                
                fig_rsi.add_trace(go.Scatter(
                    x=df_with_features['Date'],
                    y=df_with_features['RSI'],
                    mode='lines',
                    name='RSI',
                    line=dict(color='#00C9A7', width=2)
                ))
                
                # Zones de surachat/survente
                fig_rsi.add_hline(y=70, line_dash="dash", line_color="red", annotation_text="Surachat")
                fig_rsi.add_hline(y=30, line_dash="dash", line_color="green", annotation_text="Survente")
                
                fig_rsi.update_layout(
                    height=300,
                    template='plotly_dark',
                    showlegend=False,
                    yaxis_range=[0, 100]
                )
                
                st.plotly_chart(fig_rsi, use_container_width=True)
                
                # Interprétation du RSI
                if current_rsi > 70:
                    st.warning(f"⚠️ RSI: {current_rsi:.1f} - Zone de **SURACHAT** (risque de baisse)")
                elif current_rsi < 30:
                    st.success(f"✅ RSI: {current_rsi:.1f} - Zone de **SURVENTE** (opportunité d'achat)")
                else:
                    st.info(f"ℹ️ RSI: {current_rsi:.1f} - Zone **NEUTRE**")
        
        with col2:
            # MACD
            if 'MACD' in df_with_features.columns and 'MACD_Signal' in df_with_features.columns:
                st.markdown("#### 📉 MACD")
                
                fig_macd = go.Figure()
                
                fig_macd.add_trace(go.Scatter(
                    x=df_with_features['Date'],
                    y=df_with_features['MACD'],
                    mode='lines',
                    name='MACD',
                    line=dict(color='#00C9A7', width=2)
                ))
                
                fig_macd.add_trace(go.Scatter(
                    x=df_with_features['Date'],
                    y=df_with_features['MACD_Signal'],
                    mode='lines',
                    name='Signal',
                    line=dict(color='#FF6B6B', width=2)
                ))
                
                fig_macd.add_hline(y=0, line_dash="dash", line_color="white")
                
                fig_macd.update_layout(
                    height=300,
                    template='plotly_dark',
                    showlegend=True
                )
                
                st.plotly_chart(fig_macd, use_container_width=True)
                
                # Interprétation du MACD
                current_macd = df_with_features['MACD'].iloc[-1]
                current_signal = df_with_features['MACD_Signal'].iloc[-1]
                
                if current_macd > current_signal:
                    st.success(f"✅ MACD au-dessus du Signal - **Tendance HAUSSIÈRE**")
                else:
                    st.warning(f"⚠️ MACD en-dessous du Signal - **Tendance BAISSIÈRE**")
        
        # Bollinger Bands
        st.markdown("---")
        st.subheader("📊 Bollinger Bands")
        
        if all(col in df_with_features.columns for col in ['BB_Upper', 'BB_Middle', 'BB_Lower']):
            fig_bb = go.Figure()
            
            # Prix de clôture
            fig_bb.add_trace(go.Scatter(
                x=df_with_features['Date'],
                y=df_with_features['Close Price'],
                mode='lines',
                name='Prix',
                line=dict(color='white', width=2)
            ))
            
            # Bandes de Bollinger
            fig_bb.add_trace(go.Scatter(
                x=df_with_features['Date'],
                y=df_with_features['BB_Upper'],
                mode='lines',
                name='BB Supérieure',
                line=dict(color='red', width=1, dash='dash')
            ))
            
            fig_bb.add_trace(go.Scatter(
                x=df_with_features['Date'],
                y=df_with_features['BB_Middle'],
                mode='lines',
                name='BB Moyenne',
                line=dict(color='yellow', width=1)
            ))
            
            fig_bb.add_trace(go.Scatter(
                x=df_with_features['Date'],
                y=df_with_features['BB_Lower'],
                mode='lines',
                name='BB Inférieure',
                line=dict(color='green', width=1, dash='dash'),
                fill='tonexty',
                fillcolor='rgba(0, 255, 0, 0.1)'
            ))
            
            fig_bb.update_layout(
                title='Prix et Bollinger Bands',
                template='plotly_dark',
                height=400,
                showlegend=True
            )
            
            st.plotly_chart(fig_bb, use_container_width=True)
            
            # Interprétation des Bollinger Bands
            current_price = df_with_features['Close Price'].iloc[-1]
            bb_upper = df_with_features['BB_Upper'].iloc[-1]
            bb_lower = df_with_features['BB_Lower'].iloc[-1]
            bb_middle = df_with_features['BB_Middle'].iloc[-1]
            
            if current_price > bb_upper:
                st.warning("⚠️ Prix au-dessus de la bande supérieure - **Possibilité de surachat**")
            elif current_price < bb_lower:
                st.success("✅ Prix en-dessous de la bande inférieure - **Possibilité de survente**")
            else:
                position = ((current_price - bb_lower) / (bb_upper - bb_lower)) * 100
                st.info(f"ℹ️ Prix dans les bandes ({position:.1f}% de la largeur)")

if __name__ == "__main__":
    main()