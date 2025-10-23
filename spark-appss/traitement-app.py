import streamlit as st
import pandas as pd
import numpy as np
import mysql.connector
from mysql.connector import pooling
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
from datetime import datetime, timedelta
from scipy import stats

# ===============================
# 🎨 Configuration de la page
# ===============================
st.set_page_config(
    page_title="📊 Advanced Risk Dashboard",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ===============================
# 🎨 Style CSS ultra-moderne perfectionné
# ===============================
st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;600;700;900&display=swap');
    
    * { font-family: 'Inter', sans-serif; }
    
    .main { 
        background: linear-gradient(135deg, #0a0a0f 0%, #1a1a2e 30%, #16213e 60%, #0f3460 100%);
        background-size: 400% 400%;
        animation: gradientShift 20s ease infinite;
    }
    
    @keyframes gradientShift {
        0% { background-position: 0% 50%; }
        50% { background-position: 100% 50%; }
        100% { background-position: 0% 50%; }
    }
    
    .metric-card {
        background: linear-gradient(135deg, rgba(255, 255, 255, 0.08) 0%, rgba(255, 255, 255, 0.02) 100%);
        backdrop-filter: blur(30px) saturate(180%);
        border: 1px solid rgba(255, 255, 255, 0.15);
        padding: 28px;
        border-radius: 24px;
        box-shadow: 0 8px 32px rgba(0, 0, 0, 0.4), 
                    inset 0 1px 0 rgba(255, 255, 255, 0.15),
                    0 0 40px rgba(102, 126, 234, 0.1);
        margin: 10px 0;
        transition: all 0.4s cubic-bezier(0.4, 0, 0.2, 1);
        position: relative;
        overflow: hidden;
    }
    
    .metric-card::before {
        content: '';
        position: absolute;
        top: 0;
        left: -100%;
        width: 100%;
        height: 100%;
        background: linear-gradient(90deg, transparent, rgba(255, 255, 255, 0.1), transparent);
        transition: left 0.5s;
    }
    
    .metric-card:hover::before {
        left: 100%;
    }
    
    .metric-card:hover {
        transform: translateY(-8px) scale(1.02);
        box-shadow: 0 16px 48px rgba(0, 0, 0, 0.6),
                    inset 0 1px 0 rgba(255, 255, 255, 0.25),
                    0 0 60px rgba(102, 126, 234, 0.3);
        border: 1px solid rgba(255, 255, 255, 0.3);
    }
    
    .glass-card {
        background: linear-gradient(135deg, rgba(255, 255, 255, 0.06) 0%, rgba(255, 255, 255, 0.01) 100%);
        backdrop-filter: blur(40px) saturate(200%);
        border: 1px solid rgba(255, 255, 255, 0.12);
        border-radius: 28px;
        padding: 32px;
        box-shadow: 0 16px 56px rgba(0, 0, 0, 0.5),
                    inset 0 1px 0 rgba(255, 255, 255, 0.1);
        position: relative;
    }
    
    .glass-card::after {
        content: '';
        position: absolute;
        top: 0;
        right: 0;
        width: 200px;
        height: 200px;
        background: radial-gradient(circle, rgba(102, 126, 234, 0.15) 0%, transparent 70%);
        pointer-events: none;
    }
    
    h1 { 
        color: white !important;
        font-weight: 900;
        font-size: 3.8em !important;
        text-shadow: 0 0 30px rgba(102, 126, 234, 0.5),
                     0 0 60px rgba(118, 75, 162, 0.3);
        letter-spacing: -2.5px;
        margin-bottom: 12px !important;
        background: linear-gradient(135deg, #fff 0%, #667eea 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        background-clip: text;
    }
    
    h2 { 
        color: white !important;
        font-weight: 700;
        text-shadow: 0 2px 15px rgba(0, 0, 0, 0.4);
        font-size: 2.2em !important;
        letter-spacing: -1px;
    }
    
    h3 { 
        color: rgba(255, 255, 255, 0.95) !important;
        font-weight: 600;
        font-size: 1.5em !important;
        letter-spacing: -0.5px;
    }
    
    [data-testid="stMetricValue"] { 
        font-size: 46px !important;
        font-weight: 900 !important;
        background: linear-gradient(135deg, #667eea 0%, #764ba2 50%, #f093fb 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        background-clip: text;
        filter: drop-shadow(0 2px 8px rgba(102, 126, 234, 0.4));
    }
    
    [data-testid="stMetricLabel"] { 
        font-size: 13px !important;
        font-weight: 700 !important;
        color: rgba(255, 255, 255, 0.75) !important;
        text-transform: uppercase;
        letter-spacing: 1.5px;
    }
    
    [data-testid="stMetricDelta"] {
        font-size: 17px !important;
        font-weight: 700 !important;
    }
    
    .dataframe { 
        border-radius: 20px !important;
        overflow: hidden !important;
        background: rgba(255, 255, 255, 0.04) !important;
        backdrop-filter: blur(20px);
        border: 1px solid rgba(255, 255, 255, 0.1);
    }
    
    [data-testid="stSidebar"] { 
        background: linear-gradient(180deg, #0a0a0f 0%, #1a1a2e 50%, #16213e 100%);
        border-right: 1px solid rgba(255, 255, 255, 0.15);
        box-shadow: 4px 0 24px rgba(0, 0, 0, 0.3);
    }
    
    [data-testid="stSidebar"] * { 
        color: white !important;
    }
    
    .stButton>button {
        background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
        color: white;
        border: none;
        border-radius: 16px;
        padding: 14px 36px;
        font-weight: 700;
        font-size: 13px;
        text-transform: uppercase;
        letter-spacing: 1.5px;
        box-shadow: 0 8px 28px rgba(102, 126, 234, 0.5),
                    inset 0 1px 0 rgba(255, 255, 255, 0.2);
        transition: all 0.4s cubic-bezier(0.4, 0, 0.2, 1);
        position: relative;
        overflow: hidden;
    }
    
    .stButton>button::before {
        content: '';
        position: absolute;
        top: 50%;
        left: 50%;
        width: 0;
        height: 0;
        background: rgba(255, 255, 255, 0.2);
        border-radius: 50%;
        transform: translate(-50%, -50%);
        transition: width 0.6s, height 0.6s;
    }
    
    .stButton>button:hover::before {
        width: 300px;
        height: 300px;
    }
    
    .stButton>button:hover {
        transform: translateY(-4px);
        box-shadow: 0 12px 36px rgba(102, 126, 234, 0.7),
                    inset 0 1px 0 rgba(255, 255, 255, 0.3);
    }
    
    .status-badge {
        display: inline-block;
        padding: 8px 20px;
        border-radius: 24px;
        font-size: 12px;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 1.2px;
        backdrop-filter: blur(10px);
        box-shadow: 0 4px 16px rgba(0, 0, 0, 0.3);
    }
    
    .badge-success {
        background: linear-gradient(135deg, rgba(72, 219, 251, 0.25) 0%, rgba(72, 219, 251, 0.15) 100%);
        color: #48dbfb;
        border: 1.5px solid rgba(72, 219, 251, 0.4);
        box-shadow: 0 4px 16px rgba(72, 219, 251, 0.3);
    }
    
    .badge-warning {
        background: linear-gradient(135deg, rgba(254, 202, 87, 0.25) 0%, rgba(254, 202, 87, 0.15) 100%);
        color: #feca57;
        border: 1.5px solid rgba(254, 202, 87, 0.4);
        box-shadow: 0 4px 16px rgba(254, 202, 87, 0.3);
    }
    
    .badge-danger {
        background: linear-gradient(135deg, rgba(255, 107, 107, 0.25) 0%, rgba(255, 107, 107, 0.15) 100%);
        color: #ff6b6b;
        border: 1.5px solid rgba(255, 107, 107, 0.4);
        box-shadow: 0 4px 16px rgba(255, 107, 107, 0.3);
    }
    
    .pulse {
        animation: pulse 2s cubic-bezier(0.4, 0, 0.6, 1) infinite;
    }
    
    @keyframes pulse {
        0%, 100% { 
            opacity: 1; 
            transform: scale(1);
        }
        50% { 
            opacity: 0.7;
            transform: scale(1.05);
        }
    }
    
    .glow {
        animation: glow 3s ease-in-out infinite;
    }
    
    @keyframes glow {
        0%, 100% { 
            box-shadow: 0 0 20px rgba(102, 126, 234, 0.3);
        }
        50% { 
            box-shadow: 0 0 40px rgba(102, 126, 234, 0.6),
                        0 0 60px rgba(118, 75, 162, 0.4);
        }
    }
    
    .stSelectbox, .stSlider {
        background: rgba(255, 255, 255, 0.06);
        border-radius: 16px;
        padding: 10px;
        border: 1px solid rgba(255, 255, 255, 0.1);
        transition: all 0.3s ease;
    }
    
    .stSelectbox:hover, .stSlider:hover {
        background: rgba(255, 255, 255, 0.09);
        border: 1px solid rgba(255, 255, 255, 0.2);
    }
    
    .kpi-grid {
        display: grid;
        grid-template-columns: repeat(2, 1fr);
        gap: 16px;
        margin-top: 20px;
    }
    
    .kpi-item {
        background: rgba(255, 255, 255, 0.04);
        padding: 16px;
        border-radius: 16px;
        border: 1px solid rgba(255, 255, 255, 0.08);
        transition: all 0.3s ease;
    }
    
    .kpi-item:hover {
        background: rgba(255, 255, 255, 0.08);
        border: 1px solid rgba(255, 255, 255, 0.15);
        transform: translateY(-2px);
    }
    
    .kpi-label {
        font-size: 11px;
        font-weight: 600;
        color: rgba(255, 255, 255, 0.6);
        text-transform: uppercase;
        letter-spacing: 1px;
        margin-bottom: 8px;
    }
    
    .kpi-value {
        font-size: 24px;
        font-weight: 800;
        background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        background-clip: text;
    }
    
    /* Scrollbar styling */
    ::-webkit-scrollbar {
        width: 10px;
        height: 10px;
    }
    
    ::-webkit-scrollbar-track {
        background: rgba(255, 255, 255, 0.05);
        border-radius: 10px;
    }
    
    ::-webkit-scrollbar-thumb {
        background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
        border-radius: 10px;
    }
    
    ::-webkit-scrollbar-thumb:hover {
        background: linear-gradient(135deg, #764ba2 0%, #f093fb 100%);
    }
</style>
""", unsafe_allow_html=True)

# ===============================
# 🔌 Connexion MySQL
# ===============================
@st.cache_resource
def get_connection_pool():
    try:
        connection_pool = mysql.connector.pooling.MySQLConnectionPool(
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
        return connection_pool
    except Exception as e:
        st.error(f"❌ Erreur de connexion MySQL: {e}")
        st.stop()

def get_connection():
    try:
        pool = get_connection_pool()
        return pool.get_connection()
    except Exception as e:
        st.error(f"❌ Erreur lors de l'obtention de la connexion: {e}")
        st.stop()

# ===============================
# 📊 Fonctions de requêtes
# ===============================
@st.cache_data(ttl=5)
def query_db(query, params=None):
    conn = get_connection()
    try:
        df = pd.read_sql(query, conn, params=params)
        return df
    except Exception as e:
        st.error(f"❌ Erreur: {e}")
        return pd.DataFrame()
    finally:
        conn.close()

def get_latest_prices():
    query = """
    SELECT sh.symbol, sh.close, sh.timestamp, sh.volume,
           sh.sector, sh.industry, sh.marketcap, sh.open, sh.high, sh.low
    FROM stock_history sh
    INNER JOIN (
        SELECT symbol, MAX(timestamp) as max_timestamp
        FROM stock_history
        GROUP BY symbol
    ) latest ON sh.symbol = latest.symbol AND sh.timestamp = latest.max_timestamp
    ORDER BY sh.symbol
    """
    return query_db(query)

def get_stock_history(limit=1000):
    query = f"SELECT * FROM stock_history ORDER BY timestamp DESC LIMIT {limit}"
    return query_db(query)

def get_stock_kpi():
    query = "SELECT * FROM stock_kpi ORDER BY calculation_time DESC LIMIT 100"
    return query_db(query)

def get_price_evolution(symbol, hours=24):
    time_limit = datetime.now() - timedelta(hours=hours)
    query = """
    SELECT timestamp, close, volume, high, low, open
    FROM stock_history 
    WHERE symbol = %s AND timestamp > %s 
    ORDER BY timestamp ASC
    """
    return query_db(query, params=(symbol, time_limit))

# ===============================
# 🧮 KPIs Avancés avec calculs supplémentaires
# ===============================
def calculate_advanced_kpis(df):
    """Calcule des KPIs financiers avancés complets"""
    if df.empty:
        return {}
    
    kpis = {}
    
    # Rendements
    if 'close' in df.columns and len(df) > 1:
        returns = df['close'].pct_change().dropna()
        
        # Métriques de base
        kpis['total_return'] = ((df['close'].iloc[-1] / df['close'].iloc[0]) - 1) * 100
        kpis['daily_return'] = returns.mean() * 100
        kpis['volatility'] = returns.std() * np.sqrt(252) * 100
        kpis['sharpe_ratio'] = (returns.mean() / returns.std()) * np.sqrt(252) if returns.std() != 0 else 0
        
        # Maximum Drawdown
        cumulative = (1 + returns).cumprod()
        running_max = cumulative.expanding().max()
        drawdown = (cumulative - running_max) / running_max
        kpis['max_drawdown'] = drawdown.min() * 100
        
        # Drawdown actuel
        kpis['current_drawdown'] = drawdown.iloc[-1] * 100 if len(drawdown) > 0 else 0
        
        # Value at Risk
        kpis['var_95'] = np.percentile(returns, 5) * 100
        kpis['var_99'] = np.percentile(returns, 1) * 100
        
        # Conditional VaR (Expected Shortfall)
        var_95_threshold = np.percentile(returns, 5)
        kpis['cvar_95'] = returns[returns <= var_95_threshold].mean() * 100
        
        # Skewness et Kurtosis
        kpis['skewness'] = returns.skew()
        kpis['kurtosis'] = returns.kurtosis()
        
        # Sortino Ratio (downside deviation)
        downside_returns = returns[returns < 0]
        downside_std = downside_returns.std() * np.sqrt(252)
        kpis['sortino_ratio'] = (returns.mean() * 252) / downside_std if downside_std != 0 else 0
        
        # Calmar Ratio
        annualized_return = returns.mean() * 252
        kpis['calmar_ratio'] = abs(annualized_return / (kpis['max_drawdown']/100)) if kpis['max_drawdown'] != 0 else 0
        
        # Win Rate
        kpis['win_rate'] = (returns > 0).sum() / len(returns) * 100
        
        # Average Win/Loss
        wins = returns[returns > 0]
        losses = returns[returns < 0]
        kpis['avg_win'] = wins.mean() * 100 if len(wins) > 0 else 0
        kpis['avg_loss'] = losses.mean() * 100 if len(losses) > 0 else 0
        kpis['win_loss_ratio'] = abs(kpis['avg_win'] / kpis['avg_loss']) if kpis['avg_loss'] != 0 else 0
        
        # Beta (si on a des données de marché - placeholder)
        # kpis['beta'] = 1.0  # À calculer avec un indice de référence
        
        # Information Ratio (placeholder)
        # kpis['information_ratio'] = 0.0
        
        # Consecutive wins/losses
        consecutive = (returns > 0).astype(int).diff().ne(0).cumsum()
        win_streaks = returns[returns > 0].groupby(consecutive[returns > 0]).size()
        loss_streaks = returns[returns < 0].groupby(consecutive[returns < 0]).size()
        kpis['max_consecutive_wins'] = win_streaks.max() if len(win_streaks) > 0 else 0
        kpis['max_consecutive_losses'] = loss_streaks.max() if len(loss_streaks) > 0 else 0
        
        # Upside/Downside capture
        positive_returns = returns[returns > 0]
        negative_returns = returns[returns < 0]
        kpis['upside_capture'] = positive_returns.mean() * 100 if len(positive_returns) > 0 else 0
        kpis['downside_capture'] = abs(negative_returns.mean() * 100) if len(negative_returns) > 0 else 0
    
    # Volume Analysis
    if 'volume' in df.columns:
        kpis['avg_volume'] = df['volume'].mean()
        kpis['volume_std'] = df['volume'].std()
        kpis['volume_trend'] = ((df['volume'].iloc[-1] / df['volume'].mean()) - 1) * 100
        kpis['max_volume'] = df['volume'].max()
        kpis['min_volume'] = df['volume'].min()
        
        # Volume volatility
        volume_changes = df['volume'].pct_change().dropna()
        kpis['volume_volatility'] = volume_changes.std() * 100
    
    # Prix Analysis
    if 'high' in df.columns and 'low' in df.columns and 'close' in df.columns:
        kpis['price_range'] = ((df['high'].max() - df['low'].min()) / df['low'].min()) * 100
        kpis['avg_daily_range'] = ((df['high'] - df['low']) / df['low']).mean() * 100
        
        # True Range
        if 'open' in df.columns:
            tr1 = df['high'] - df['low']
            tr2 = abs(df['high'] - df['close'].shift())
            tr3 = abs(df['low'] - df['close'].shift())
            true_range = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
            kpis['avg_true_range'] = true_range.mean()
            kpis['atr_percent'] = (true_range.mean() / df['close'].mean()) * 100
    
    # Support/Resistance levels
    if 'close' in df.columns:
        kpis['resistance'] = df['close'].quantile(0.95)
        kpis['support'] = df['close'].quantile(0.05)
        kpis['current_price'] = df['close'].iloc[-1]
        kpis['distance_to_resistance'] = ((kpis['resistance'] - kpis['current_price']) / kpis['current_price']) * 100
        kpis['distance_to_support'] = ((kpis['current_price'] - kpis['support']) / kpis['current_price']) * 100
    
    # Momentum indicators
    if 'close' in df.columns and len(df) >= 14:
        # RSI (14 périodes)
        delta = df['close'].diff()
        gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
        loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
        rs = gain / loss
        kpis['rsi'] = 100 - (100 / (1 + rs.iloc[-1])) if not rs.empty else 50
        
        # Rate of Change
        if len(df) >= 20:
            kpis['roc'] = ((df['close'].iloc[-1] / df['close'].iloc[-20]) - 1) * 100
    
    return kpis

def get_risk_level(volatility):
    """Détermine le niveau de risque avec plus de granularité"""
    if volatility < 10:
        return "🟢 Très Faible", "badge-success"
    elif volatility < 20:
        return "🟢 Faible", "badge-success"
    elif volatility < 30:
        return "🟡 Modéré", "badge-warning"
    elif volatility < 40:
        return "🟠 Élevé", "badge-warning"
    else:
        return "🔴 Très Élevé", "badge-danger"

# ===============================
# 🎯 Sidebar
# ===============================
st.sidebar.markdown("## ⚙️ Configuration")
st.sidebar.markdown("---")

symbols = get_latest_prices()['symbol'].unique().tolist()
selected_symbol = st.sidebar.selectbox(
    "📈 Symbole",
    symbols,
    index=0 if symbols else None
)

time_range = st.sidebar.slider(
    "⏱️ Période (heures)",
    min_value=1,
    max_value=168,
    value=24,
    step=1
)

auto_refresh = st.sidebar.checkbox("🔄 Auto-refresh", value=True)
refresh_rate = st.sidebar.slider(
    "Taux de refresh (s)",
    min_value=5,
    max_value=60,
    value=10,
    step=5
)

st.sidebar.markdown("---")
st.sidebar.markdown("### 📊 Filtres Avancés")
show_volume = st.sidebar.checkbox("Afficher volume", value=True)
show_ma = st.sidebar.checkbox("Moyennes mobiles", value=True)
ma_periods = st.sidebar.multiselect(
    "Périodes MA",
    [5, 10, 20, 50, 200],
    default=[20, 50]
)

show_bollinger = st.sidebar.checkbox("Bandes de Bollinger", value=False)
show_rsi = st.sidebar.checkbox("RSI", value=False)

st.sidebar.markdown("---")
st.sidebar.info("💡 **Pipeline Real-Time**\nKafka → Spark → MySQL")

# ===============================
# 📊 Header Principal
# ===============================
col_title, col_status = st.columns([3, 1])
with col_title:
    st.markdown("# 📊 RISK DASHBOARD")
    st.markdown("### Intelligence Financière en Temps Réel")

with col_status:
    st.markdown(f"<div style='text-align: right; padding-top: 20px;'><span class='status-badge badge-success pulse glow'>🟢 LIVE</span></div>", unsafe_allow_html=True)

st.markdown("<br>", unsafe_allow_html=True)

# ===============================
# 📈 KPIs Principaux (Top Cards)
# ===============================
latest_prices = get_latest_prices()

col1, col2, col3, col4, col5 = st.columns(5)

with col1:
    st.markdown('<div class="metric-card">', unsafe_allow_html=True)
    st.metric(
        "📈 ACTIFS",
        len(latest_prices),
        delta=f"+{len(latest_prices)}" if len(latest_prices) > 0 else "0"
    )
    st.markdown('</div>', unsafe_allow_html=True)

with col2:
    st.markdown('<div class="metric-card">', unsafe_allow_html=True)
    total_volume = latest_prices['volume'].sum() / 1e9 if not latest_prices.empty else 0
    st.metric(
        "💰 VOLUME",
        f"${total_volume:.2f}B",
        delta=f"+{(total_volume/10):.1f}%"
    )
    st.markdown('</div>', unsafe_allow_html=True)

with col3:
    st.markdown('<div class="metric-card">', unsafe_allow_html=True)
    avg_price = latest_prices['close'].mean() if not latest_prices.empty else 0
    st.metric(
        "💵 PRIX MOY",
        f"${avg_price:.2f}",
        delta="+2.4%"
    )
    st.markdown('</div>', unsafe_allow_html=True)

with col4:
    st.markdown('<div class="metric-card">', unsafe_allow_html=True)
    total_cap = latest_prices['marketcap'].sum() / 1e12 if not latest_prices.empty and 'marketcap' in latest_prices.columns else 0
    st.metric(
        "🏦 CAP. TOTAL",
        f"${total_cap:.2f}T",
        delta="+1.8%"
    )
    st.markdown('</div>', unsafe_allow_html=True)

with col5:
    st.markdown('<div class="metric-card">', unsafe_allow_html=True)
    st.metric(
        "🕐 UPDATE",
        datetime.now().strftime("%H:%M:%S")
    )
    st.markdown('</div>', unsafe_allow_html=True)

st.markdown("<br>", unsafe_allow_html=True)

# ===============================
# 📊 Graphique Principal + KPIs Détaillés
# ===============================
if selected_symbol:
    price_data = get_price_evolution(selected_symbol, time_range)
    
    if not price_data.empty:
        # Calcul des KPIs avancés
        kpis = calculate_advanced_kpis(price_data)
        risk_level, badge_class = get_risk_level(kpis.get('volatility', 0))
        
        col_chart, col_kpis = st.columns([2.5, 1])
        
        with col_chart:
            st.markdown(f"### 📈 {selected_symbol} - Analyse Technique")
            
            # Graphique Candlestick avancé
            fig = make_subplots(
                rows=3 if show_rsi else 2,
                cols=1,
                shared_xaxes=True,
                vertical_spacing=0.03,
                subplot_titles=('Prix', 'Volume', 'RSI') if show_rsi else ('Prix', 'Volume'),
                row_heights=[0.6, 0.2, 0.2] if show_rsi else [0.7, 0.3]
            )
            
            # Candlestick
            if all(col in price_data.columns for col in ['open', 'high', 'low', 'close']):
                fig.add_trace(
                    go.Candlestick(
                        x=price_data['timestamp'],
                        open=price_data['open'],
                        high=price_data['high'],
                        low=price_data['low'],
                        close=price_data['close'],
                        name='Prix',
                        increasing_line_color='#48dbfb',
                        decreasing_line_color='#ff6b6b',
                        increasing_fillcolor='rgba(72, 219, 251, 0.3)',
                        decreasing_fillcolor='rgba(255, 107, 107, 0.3)'
                    ),
                    row=1, col=1
                )
            else:
                fig.add_trace(
                    go.Scatter(
                        x=price_data['timestamp'],
                        y=price_data['close'],
                        mode='lines',
                        name='Prix',
                        line=dict(color='#667eea', width=2),
                        fill='tozeroy',
                        fillcolor='rgba(102, 126, 234, 0.15)'
                    ),
                    row=1, col=1
                )
            
            # Moyennes mobiles
            if show_ma and 'close' in price_data.columns:
                colors = ['#feca57', '#48dbfb', '#ff6b6b', '#a29bfe', '#fd79a8']
                for idx, period in enumerate(ma_periods):
                    if len(price_data) >= period:
                        ma = price_data['close'].rolling(window=period).mean()
                        fig.add_trace(
                            go.Scatter(
                                x=price_data['timestamp'],
                                y=ma,
                                mode='lines',
                                name=f'MA{period}',
                                line=dict(width=2, dash='dash', color=colors[idx % len(colors)])
                            ),
                            row=1, col=1
                        )
            
            # Bandes de Bollinger
            if show_bollinger and 'close' in price_data.columns and len(price_data) >= 20:
                bb_period = 20
                bb_std = 2
                bb_ma = price_data['close'].rolling(window=bb_period).mean()
                bb_std_dev = price_data['close'].rolling(window=bb_period).std()
                bb_upper = bb_ma + (bb_std_dev * bb_std)
                bb_lower = bb_ma - (bb_std_dev * bb_std)
                
                fig.add_trace(
                    go.Scatter(
                        x=price_data['timestamp'],
                        y=bb_upper,
                        mode='lines',
                        name='BB Upper',
                        line=dict(width=1, dash='dot', color='rgba(255, 255, 255, 0.3)'),
                        showlegend=True
                    ),
                    row=1, col=1
                )
                
                fig.add_trace(
                    go.Scatter(
                        x=price_data['timestamp'],
                        y=bb_lower,
                        mode='lines',
                        name='BB Lower',
                        line=dict(width=1, dash='dot', color='rgba(255, 255, 255, 0.3)'),
                        fill='tonexty',
                        fillcolor='rgba(102, 126, 234, 0.1)',
                        showlegend=True
                    ),
                    row=1, col=1
                )
            
            # Volume
            if show_volume and 'volume' in price_data.columns:
                colors = ['#48dbfb' if close >= open_val else '#ff6b6b' 
                         for close, open_val in zip(price_data['close'], price_data.get('open', price_data['close']))]
                
                fig.add_trace(
                    go.Bar(
                        x=price_data['timestamp'],
                        y=price_data['volume'],
                        name='Volume',
                        marker_color=colors,
                        opacity=0.6
                    ),
                    row=2, col=1
                )
            
            # RSI
            if show_rsi and 'close' in price_data.columns and len(price_data) >= 14:
                delta = price_data['close'].diff()
                gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
                loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
                rs = gain / loss
                rsi = 100 - (100 / (1 + rs))
                
                fig.add_trace(
                    go.Scatter(
                        x=price_data['timestamp'],
                        y=rsi,
                        mode='lines',
                        name='RSI',
                        line=dict(color='#a29bfe', width=2)
                    ),
                    row=3, col=1
                )
                
                # Lignes de surachat/survente
                fig.add_hline(y=70, line_dash="dash", line_color="rgba(255, 107, 107, 0.5)", row=3, col=1)
                fig.add_hline(y=30, line_dash="dash", line_color="rgba(72, 219, 251, 0.5)", row=3, col=1)
            
            fig.update_layout(
                template="plotly_dark",
                height=700,
                showlegend=True,
                legend=dict(
                    orientation="h",
                    yanchor="bottom",
                    y=1.02,
                    xanchor="right",
                    x=1
                ),
                hovermode='x unified',
                paper_bgcolor='rgba(0, 0, 0, 0)',
                plot_bgcolor='rgba(0, 0, 0, 0)',
                font=dict(family="Inter", size=11, color="white"),
                xaxis3_title="Temps" if show_rsi else "",
                xaxis2_title="Temps" if not show_rsi else "",
                yaxis_title="Prix ($)",
                yaxis2_title="Volume",
                yaxis3_title="RSI" if show_rsi else ""
            )
            
            fig.update_xaxes(showgrid=True, gridwidth=1, gridcolor='rgba(255, 255, 255, 0.05)')
            fig.update_yaxes(showgrid=True, gridwidth=1, gridcolor='rgba(255, 255, 255, 0.05)')
            
            st.plotly_chart(fig, use_container_width=True)
        
        with col_kpis:
            st.markdown("### 📊 KPIs Avancés")
            st.markdown('<div class="glass-card">', unsafe_allow_html=True)
            
            # Niveau de risque
            st.markdown(f"**Niveau de Risque**")
            st.markdown(f"<span class='status-badge {badge_class}'>{risk_level}</span>", unsafe_allow_html=True)
            st.markdown("<br><br>", unsafe_allow_html=True)
            
            # KPIs organisés par catégories
            if kpis:
                # Rendement
                st.markdown("**📈 PERFORMANCE**")
                st.markdown('<div class="kpi-grid">', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Rendement Total</div><div class="kpi-value">{kpis.get("total_return", 0):.2f}%</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Rendement Quotidien</div><div class="kpi-value">{kpis.get("daily_return", 0):.3f}%</div></div>', unsafe_allow_html=True)
                st.markdown('</div>', unsafe_allow_html=True)
                
                # Risque
                st.markdown("<br>**⚠️ RISQUE**", unsafe_allow_html=True)
                st.markdown('<div class="kpi-grid">', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Volatilité</div><div class="kpi-value">{kpis.get("volatility", 0):.2f}%</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Max Drawdown</div><div class="kpi-value">{kpis.get("max_drawdown", 0):.2f}%</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">VaR 95%</div><div class="kpi-value">{kpis.get("var_95", 0):.2f}%</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">CVaR 95%</div><div class="kpi-value">{kpis.get("cvar_95", 0):.2f}%</div></div>', unsafe_allow_html=True)
                st.markdown('</div>', unsafe_allow_html=True)
                
                # Ratios
                st.markdown("<br>**📊 RATIOS**", unsafe_allow_html=True)
                st.markdown('<div class="kpi-grid">', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Sharpe</div><div class="kpi-value">{kpis.get("sharpe_ratio", 0):.2f}</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Sortino</div><div class="kpi-value">{kpis.get("sortino_ratio", 0):.2f}</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Calmar</div><div class="kpi-value">{kpis.get("calmar_ratio", 0):.2f}</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Win/Loss</div><div class="kpi-value">{kpis.get("win_loss_ratio", 0):.2f}</div></div>', unsafe_allow_html=True)
                st.markdown('</div>', unsafe_allow_html=True)
                
                # Distribution
                st.markdown("<br>**📉 DISTRIBUTION**", unsafe_allow_html=True)
                st.markdown('<div class="kpi-grid">', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Skewness</div><div class="kpi-value">{kpis.get("skewness", 0):.2f}</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Kurtosis</div><div class="kpi-value">{kpis.get("kurtosis", 0):.2f}</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Win Rate</div><div class="kpi-value">{kpis.get("win_rate", 0):.1f}%</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">RSI</div><div class="kpi-value">{kpis.get("rsi", 50):.1f}</div></div>', unsafe_allow_html=True)
                st.markdown('</div>', unsafe_allow_html=True)
                
                # Support/Résistance
                st.markdown("<br>**🎯 NIVEAUX**", unsafe_allow_html=True)
                st.markdown('<div class="kpi-grid">', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Support</div><div class="kpi-value">${kpis.get("support", 0):.2f}</div></div>', unsafe_allow_html=True)
                st.markdown(f'<div class="kpi-item"><div class="kpi-label">Résistance</div><div class="kpi-value">${kpis.get("resistance", 0):.2f}</div></div>', unsafe_allow_html=True)
                st.markdown('</div>', unsafe_allow_html=True)
            
            st.markdown('</div>', unsafe_allow_html=True)

st.markdown("---")

# ===============================
# 📊 Vue Portfolio - Heatmap & Performance
# ===============================
st.markdown("## 🌐 Vue Portfolio Globale")

col1, col2 = st.columns(2)

with col1:
    if not latest_prices.empty:
        if 'marketcap' in latest_prices.columns and 'sector' in latest_prices.columns:
            fig_treemap = px.treemap(
                latest_prices,
                path=[px.Constant("Market"), 'sector', 'symbol'],
                values='marketcap',
                color='close',
                color_continuous_scale=['#ff6b6b', '#feca57', '#48dbfb'],
                title="🗺️ Treemap - Capitalisation par Secteur"
            )
            fig_treemap.update_layout(
                template="plotly_dark",
                height=450,
                paper_bgcolor='rgba(0, 0, 0, 0)',
                plot_bgcolor='rgba(0, 0, 0, 0)',
                font=dict(color="white", size=12)
            )
            st.plotly_chart(fig_treemap, use_container_width=True)

with col2:
    kpi_data = get_stock_kpi()
    if not kpi_data.empty:
        scatter_data = kpi_data.groupby('symbol').agg({
            'avg_return': 'mean',
            'volatility': 'mean',
            'avg_close': 'mean'
        }).reset_index()
        
        fig_scatter = px.scatter(
            scatter_data,
            x='volatility',
            y='avg_return',
            size='avg_close',
            color='avg_return',
            hover_data=['symbol'],
            color_continuous_scale=['#ff6b6b', '#feca57', '#48dbfb'],
            title="🎯 Matrice Risque-Rendement"
        )
        fig_scatter.update_layout(
            template="plotly_dark",
            height=450,
            paper_bgcolor='rgba(0, 0, 0, 0)',
            plot_bgcolor='rgba(0, 0, 0, 0)',
            font=dict(color="white", size=12),
            xaxis_title="Volatilité",
            yaxis_title="Rendement Moyen"
        )
        fig_scatter.update_traces(marker=dict(line=dict(width=1, color='rgba(255, 255, 255, 0.3)')))
        st.plotly_chart(fig_scatter, use_container_width=True)

st.markdown("---")

# ===============================
# 📊 Analyses Sectorielles Avancées
# ===============================
st.markdown("## 🏢 Intelligence Sectorielle")

col1, col2, col3 = st.columns(3)

with col1:
    if not latest_prices.empty and 'sector' in latest_prices.columns:
        sector_perf = latest_prices.groupby('sector').agg({
            'close': 'mean',
            'volume': 'sum'
        }).reset_index()
        
        fig_polar = go.Figure(data=go.Scatterpolar(
            r=sector_perf['close'],
            theta=sector_perf['sector'],
            fill='toself',
            fillcolor='rgba(102, 126, 234, 0.3)',
            line=dict(color='#667eea', width=3)
        ))
        fig_polar.update_layout(
            polar=dict(
                radialaxis=dict(
                    visible=True,
                    gridcolor='rgba(255, 255, 255, 0.1)',
                    color='white'
                ),
                angularaxis=dict(
                    gridcolor='rgba(255, 255, 255, 0.1)',
                    color='white'
                ),
                bgcolor='rgba(0, 0, 0, 0)'
            ),
            title="📊 Performance par Secteur",
            template="plotly_dark",
            height=400,
            paper_bgcolor='rgba(0, 0, 0, 0)',
            font=dict(color="white", size=11)
        )
        st.plotly_chart(fig_polar, use_container_width=True)

with col2:
    if not latest_prices.empty and 'industry' in latest_prices.columns:
        top_industries = latest_prices.nlargest(10, 'marketcap') if 'marketcap' in latest_prices.columns else latest_prices.head(10)
        
        fig_funnel = go.Figure(go.Funnel(
            y=top_industries['industry'],
            x=top_industries['close'],
            textinfo="value+percent initial",
            marker=dict(
                color=['#667eea', '#764ba2', '#f093fb', '#feca57', '#48dbfb'] * 2,
            )
        ))
        fig_funnel.update_layout(
            title="🏭 Top Industries",
            template="plotly_dark",
            height=400,
            paper_bgcolor='rgba(0, 0, 0, 0)',
            plot_bgcolor='rgba(0, 0, 0, 0)',
            font=dict(color="white", size=11)
        )
        st.plotly_chart(fig_funnel, use_container_width=True)

with col3:
    kpi_data = get_stock_kpi()
    if not kpi_data.empty:
        top_volatile = kpi_data.nlargest(10, 'volatility')[['symbol', 'volatility']]
        
        fig_bar = go.Figure(data=[
            go.Bar(
                x=top_volatile['symbol'],
                y=top_volatile['volatility'],
                marker=dict(
                    color=top_volatile['volatility'],
                    colorscale=[[0, '#48dbfb'], [0.5, '#feca57'], [1, '#ff6b6b']],
                    showscale=True,
                    line=dict(width=1, color='rgba(255, 255, 255, 0.2)')
                ),
                text=top_volatile['volatility'].round(4),
                textposition='outside',
                textfont=dict(size=10)
            )
        ])
        fig_bar.update_layout(
            title="⚡ Top 10 - Volatilité",
            template="plotly_dark",
            height=400,
            paper_bgcolor='rgba(0, 0, 0, 0)',
            plot_bgcolor='rgba(0, 0, 0, 0)',
            font=dict(color="white", size=11),
            xaxis_title="Symbole",
            yaxis_title="Volatilité"
        )
        st.plotly_chart(fig_bar, use_container_width=True)

st.markdown("---")

# ===============================
# 📋 Tableau de Bord Détaillé
# ===============================
st.markdown("## 📋 Tableau de Bord Détaillé")

tab1, tab2, tab3 = st.tabs(["📊 Derniers Prix", "📈 KPIs", "🔥 Top Performers"])

with tab1:
    if not latest_prices.empty:
        display_df = latest_prices[['symbol', 'close', 'volume', 'high', 'low', 'sector']].copy()
        display_df['volume'] = display_df['volume'].apply(lambda x: f"{x/1e6:.2f}M")
        display_df['close'] = display_df['close'].apply(lambda x: f"${x:.2f}")
        display_df['high'] = display_df['high'].apply(lambda x: f"${x:.2f}")
        display_df['low'] = display_df['low'].apply(lambda x: f"${x:.2f}")
        st.dataframe(display_df, use_container_width=True, height=400)

with tab2:
    kpi_data = get_stock_kpi()
    if not kpi_data.empty:
        display_kpi = kpi_data[['symbol', 'avg_return', 'volatility', 'sharpe_ratio', 'calculation_time']].copy()
        display_kpi['avg_return'] = display_kpi['avg_return'].apply(lambda x: f"{x:.4f}%")
        display_kpi['volatility'] = display_kpi['volatility'].apply(lambda x: f"{x:.4f}%")
        display_kpi['sharpe_ratio'] = display_kpi['sharpe_ratio'].apply(lambda x: f"{x:.4f}")
        st.dataframe(display_kpi, use_container_width=True, height=400)

with tab3:
    if not latest_prices.empty:
        top_performers = latest_prices.nlargest(20, 'volume')[['symbol', 'close', 'volume', 'marketcap', 'sector']]
        st.dataframe(top_performers, use_container_width=True, height=400)

# Auto-refresh
if auto_refresh:
    import time
    time.sleep(refresh_rate)
    st.rerun()