from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import mysql.connector
from datetime import datetime

# ===============================
# 🔧 Configuration Spark
# ===============================
spark = SparkSession.builder \
    .appName("MacroDataConsumer") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("✅ Spark Session initialisée")

# ===============================
# 📊 Schéma des données macro
# ===============================
macro_schema = StructType([
    StructField("indicator", StringType(), True),
    StructField("name", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("data_date", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("category", StringType(), True)
])

# ===============================
# 🔌 Configuration MySQL
# ===============================
MYSQL_CONFIG = {
    "host": "host.docker.internal",
    "port": 3306,
    "database": "risk_db",
    "user": "root",
    "password": ""
}

def create_tables():
    """Crée les tables MySQL si elles n'existent pas"""
    try:
        conn = mysql.connector.connect(**MYSQL_CONFIG)
        cursor = conn.cursor()
        
        # Table pour les données macro brutes
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS macro_data (
            id INT AUTO_INCREMENT PRIMARY KEY,
            indicator VARCHAR(50) NOT NULL,
            name VARCHAR(200),
            value DOUBLE,
            data_date DATE,
            timestamp DATETIME,
            category VARCHAR(50),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            INDEX idx_indicator (indicator),
            INDEX idx_category (category),
            INDEX idx_timestamp (timestamp)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
        """)
        
        # Table pour les KPIs macro agrégés
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS macro_kpi (
            id INT AUTO_INCREMENT PRIMARY KEY,
            indicator VARCHAR(50) NOT NULL,
            category VARCHAR(50),
            avg_value DOUBLE,
            min_value DOUBLE,
            max_value DOUBLE,
            std_dev DOUBLE,
            latest_value DOUBLE,
            change_1h DOUBLE,
            change_24h DOUBLE,
            change_7d DOUBLE,
            calculation_time DATETIME,
            INDEX idx_indicator (indicator),
            INDEX idx_category (category),
            INDEX idx_calc_time (calculation_time)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
        """)
        
        # Table pour les corrélations entre indicateurs
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS macro_correlations (
            id INT AUTO_INCREMENT PRIMARY KEY,
            indicator1 VARCHAR(50),
            indicator2 VARCHAR(50),
            correlation DOUBLE,
            calculation_time DATETIME,
            INDEX idx_indicators (indicator1, indicator2)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
        """)
        
        # Table pour les alertes macro
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS macro_alerts (
            id INT AUTO_INCREMENT PRIMARY KEY,
            indicator VARCHAR(50),
            alert_type VARCHAR(50),
            message TEXT,
            severity VARCHAR(20),
            value DOUBLE,
            threshold DOUBLE,
            timestamp DATETIME,
            INDEX idx_indicator (indicator),
            INDEX idx_timestamp (timestamp)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
        """)
        
        conn.commit()
        cursor.close()
        conn.close()
        
        print("✅ Tables MySQL créées avec succès")
        
    except Exception as e:
        print(f"❌ Erreur lors de la création des tables: {e}")

# ===============================
# 📥 Lecture du stream Kafka
# ===============================
def read_kafka_stream():
    """Lit le stream Kafka des données macro"""
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", "macro_data") \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    print("✅ Stream Kafka connecté")
    return df

# ===============================
# 🔄 Transformation des données
# ===============================
def transform_macro_data(df):
    """Transforme et enrichit les données macro"""
    
    # Parse JSON
    parsed_df = df.select(
        from_json(col("value").cast("string"), macro_schema).alias("data"),
        col("timestamp").alias("kafka_timestamp")
    ).select("data.*", "kafka_timestamp")
    
    # Enrichissement
    enriched_df = parsed_df \
        .withColumn("processed_at", current_timestamp()) \
        .withColumn("year", year(col("timestamp"))) \
        .withColumn("month", month(col("timestamp"))) \
        .withColumn("day", dayofmonth(col("timestamp"))) \
        .withColumn("hour", hour(col("timestamp")))
    
    return enriched_df

# ===============================
# 💾 Écriture dans MySQL
# ===============================
def write_to_mysql(batch_df, batch_id):
    """Écrit un batch dans MySQL"""
    
    if batch_df.isEmpty():
        print(f"⚠️  Batch {batch_id} vide - ignoré")
        return
    
    try:
        # Conversion en Pandas pour insertion
        pandas_df = batch_df.toPandas()
        
        conn = mysql.connector.connect(**MYSQL_CONFIG)
        cursor = conn.cursor()
        
        # Insertion des données brutes
        for _, row in pandas_df.iterrows():
            try:
                cursor.execute("""
                INSERT INTO macro_data 
                (indicator, name, value, data_date, timestamp, category)
                VALUES (%s, %s, %s, %s, %s, %s)
                """, (
                    row['indicator'],
                    row['name'],
                    float(row['value']) if row['value'] else None,
                    row['data_date'],
                    row['timestamp'],
                    row['category']
                ))
            except Exception as e:
                print(f"⚠️  Erreur insertion row: {e}")
                continue
        
        conn.commit()
        
        # Calcul des KPIs
        calculate_macro_kpis(cursor, conn)
        
        # Détection d'alertes
        detect_macro_alerts(cursor, conn, pandas_df)
        
        cursor.close()
        conn.close()
        
        print(f"✅ Batch {batch_id}: {len(pandas_df)} enregistrements traités")
        
    except Exception as e:
        print(f"❌ Erreur batch {batch_id}: {e}")

def calculate_macro_kpis(cursor, conn):
    """Calcule les KPIs macro agrégés"""
    
    try:
        # KPIs par indicateur
        cursor.execute("""
        INSERT INTO macro_kpi 
        (indicator, category, avg_value, min_value, max_value, std_dev, 
         latest_value, calculation_time)
        SELECT 
            indicator,
            category,
            AVG(value) as avg_value,
            MIN(value) as min_value,
            MAX(value) as max_value,
            STDDEV(value) as std_dev,
            (SELECT value FROM macro_data m2 
             WHERE m2.indicator = m1.indicator 
             ORDER BY timestamp DESC LIMIT 1) as latest_value,
            NOW() as calculation_time
        FROM macro_data m1
        WHERE timestamp >= DATE_SUB(NOW(), INTERVAL 24 HOUR)
        GROUP BY indicator, category
        ON DUPLICATE KEY UPDATE
            avg_value = VALUES(avg_value),
            min_value = VALUES(min_value),
            max_value = VALUES(max_value),
            std_dev = VALUES(std_dev),
            latest_value = VALUES(latest_value),
            calculation_time = VALUES(calculation_time)
        """)
        
        # Calcul des variations
        cursor.execute("""
        UPDATE macro_kpi mk
        SET 
            change_1h = (
                SELECT ((m1.value - m2.value) / m2.value * 100)
                FROM macro_data m1
                JOIN macro_data m2 ON m1.indicator = m2.indicator
                WHERE m1.indicator = mk.indicator
                AND m1.timestamp = (SELECT MAX(timestamp) FROM macro_data WHERE indicator = mk.indicator)
                AND m2.timestamp = (SELECT MAX(timestamp) FROM macro_data 
                                   WHERE indicator = mk.indicator 
                                   AND timestamp <= DATE_SUB(NOW(), INTERVAL 1 HOUR))
            ),
            change_24h = (
                SELECT ((m1.value - m2.value) / m2.value * 100)
                FROM macro_data m1
                JOIN macro_data m2 ON m1.indicator = m2.indicator
                WHERE m1.indicator = mk.indicator
                AND m1.timestamp = (SELECT MAX(timestamp) FROM macro_data WHERE indicator = mk.indicator)
                AND m2.timestamp = (SELECT MAX(timestamp) FROM macro_data 
                                   WHERE indicator = mk.indicator 
                                   AND timestamp <= DATE_SUB(NOW(), INTERVAL 24 HOUR))
            )
        """)
        
        conn.commit()
        print("✅ KPIs macro calculés")
        
    except Exception as e:
        print(f"⚠️  Erreur calcul KPIs: {e}")

def detect_macro_alerts(cursor, conn, df):
    """Détecte les alertes sur les indicateurs macro"""
    
    ALERT_THRESHOLDS = {
        'UNRATE': {'high': 7.0, 'low': 3.0},  # Taux de chômage
        'CPIAUCSL': {'change_rate': 5.0},     # Inflation
        'FEDFUNDS': {'change_rate': 10.0},    # Taux FED
        'DGS10': {'high': 5.0, 'low': 1.0},   # Taux 10 ans
        'DCOILWTICO': {'change_rate': 15.0}    # Prix pétrole
    }
    
    try:
        for _, row in df.iterrows():
            indicator = row['indicator']
            value = float(row['value']) if row['value'] else 0
            
            if indicator in ALERT_THRESHOLDS:
                thresholds = ALERT_THRESHOLDS[indicator]
                
                # Alerte seuil haut
                if 'high' in thresholds and value > thresholds['high']:
                    cursor.execute("""
                    INSERT INTO macro_alerts 
                    (indicator, alert_type, message, severity, value, threshold, timestamp)
                    VALUES (%s, %s, %s, %s, %s, %s, NOW())
                    """, (
                        indicator,
                        'THRESHOLD_HIGH',
                        f"{row['name']} dépasse le seuil haut: {value:.2f}",
                        'WARNING',
                        value,
                        thresholds['high']
                    ))
                
                # Alerte seuil bas
                if 'low' in thresholds and value < thresholds['low']:
                    cursor.execute("""
                    INSERT INTO macro_alerts 
                    (indicator, alert_type, message, severity, value, threshold, timestamp)
                    VALUES (%s, %s, %s, %s, %s, %s, NOW())
                    """, (
                        indicator,
                        'THRESHOLD_LOW',
                        f"{row['name']} en dessous du seuil bas: {value:.2f}",
                        'INFO',
                        value,
                        thresholds['low']
                    ))
                
                # Alerte variation importante
                if 'change_rate' in thresholds:
                    cursor.execute("""
                    SELECT value FROM macro_data 
                    WHERE indicator = %s 
                    AND timestamp < %s
                    ORDER BY timestamp DESC LIMIT 1
                    """, (indicator, row['timestamp']))
                    
                    prev_result = cursor.fetchone()
                    if prev_result:
                        prev_value = prev_result[0]
                        change_pct = abs((value - prev_value) / prev_value * 100)
                        
                        if change_pct > thresholds['change_rate']:
                            cursor.execute("""
                            INSERT INTO macro_alerts 
                            (indicator, alert_type, message, severity, value, threshold, timestamp)
                            VALUES (%s, %s, %s, %s, %s, %s, NOW())
                            """, (
                                indicator,
                                'VOLATILITY_HIGH',
                                f"{row['name']} - Variation importante: {change_pct:.2f}%",
                                'CRITICAL',
                                value,
                                thresholds['change_rate']
                            ))
        
        conn.commit()
        
    except Exception as e:
        print(f"⚠️  Erreur détection alertes: {e}")

# ===============================
# 🚀 Pipeline principal
# ===============================
def start_macro_consumer():
    """Démarre le consommateur Spark pour données macro"""
    
    print("🚀 Démarrage du consommateur macro Spark...")
    
    # Création des tables
    create_tables()
    
    # Lecture du stream
    raw_stream = read_kafka_stream()
    
    # Transformation
    transformed_stream = transform_macro_data(raw_stream)
    
    # Écriture dans MySQL
    query = transformed_stream \
        .writeStream \
        .foreachBatch(write_to_mysql) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/macro_checkpoint") \
        .trigger(processingTime='30 seconds') \
        .start()
    
    print("✅ Pipeline macro démarré")
    print("📊 Consommation des données en cours...")
    print("🔄 Mise à jour toutes les 30 secondes")
    print("\n⏸️  Appuyez sur Ctrl+C pour arrêter\n")
    
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\n🛑 Arrêt du consommateur...")
        query.stop()
        spark.stop()
        print("✅ Consommateur arrêté proprement")

if __name__ == "__main__":
    start_macro_consumer()