-- Fichier SQL pour créer le schéma de la base de données Risk Finance

-- Créer la base de données
CREATE DATABASE risk_db;

-- Se connecter à la base
\c risk_db;

-- =====================
-- Table : raw_data_yahoo
-- =====================
CREATE TABLE raw_data_yahoo (
    id SERIAL PRIMARY KEY,
    ticker VARCHAR(10) NOT NULL,
    date DATE NOT NULL,
    open FLOAT,
    high FLOAT,
    low FLOAT,
    close FLOAT,
    adj_close FLOAT,
    volume BIGINT
);
CREATE INDEX idx_yahoo_ticker_date ON raw_data_yahoo(ticker, date);


-- =====================
-- Table : macro_indicators
-- =====================
CREATE TABLE macro_indicators (
    id SERIAL PRIMARY KEY,
    indicator_name VARCHAR(50),
    date DATE,
    value FLOAT
);
CREATE INDEX idx_macro_indicator_date ON macro_indicators(indicator_name, date);

-- =====================
-- Table : risk_metrics
-- =====================
CREATE TABLE risk_metrics (
    id SERIAL PRIMARY KEY,
    asset_type VARCHAR(10) NOT NULL,       -- 'STOCK', 'CRYPTO', 'MACRO'
    ticker_symbol VARCHAR(10),             -- ex: 'AAPL', 'BTC', NULL pour macro
    start_time TIMESTAMP NOT NULL,         -- début de la période d'agrégation
    end_time TIMESTAMP NOT NULL,           -- fin de la période d'agrégation
    volatility FLOAT,
    var_5 FLOAT,
    drawdown FLOAT,
    sharpe_ratio FLOAT,
    beta FLOAT
);
CREATE INDEX idx_metrics_ticker_date ON risk_metrics(ticker_symbol, start_time, end_time);
