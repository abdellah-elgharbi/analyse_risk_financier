# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, stddev, count, window, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, TimestampType
import mysql.connector
from mysql.connector import Error

# ===============================
# 🔹 Spark Session avec Kafka et MySQL
# ===============================
spark = SparkSession.builder \
    .appName("RiskPipeline") \
    .master("local[*]") \
    .config("spark.jars", "/opt/spark/jars/mysql-connector-j-8.0.33.jar") \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ===============================
# 🔹 Schéma des messages Kafka
# ===============================
schema = StructType([
    StructField("symbol", StringType()),
    StructField("timestamp", StringType()),
    StructField("open", DoubleType()),
    StructField("high", DoubleType()),
    StructField("low", DoubleType()),
    StructField("close", DoubleType()),
    StructField("volume", LongType()),
    StructField("shortName", StringType()),
    StructField("sector", StringType()),
    StructField("industry", StringType()),
    StructField("marketCap", DoubleType()),
    StructField("beta", DoubleType()),
    StructField("debtToEquity", DoubleType()),
    StructField("dividendYield", DoubleType()),
    StructField("country", StringType()),
    StructField("currency", StringType()),
    StructField("exchange", StringType())
])

KAFKA_BROKER = "kafka:29092"

# ===============================
# 🔹 Configuration MySQL JDBC
# ===============================
MYSQL_CONFIG = {
    "url": "jdbc:mysql://host.docker.internal:3306/risk_db",
    "user": "root",
    "password": "",
    "driver": "com.mysql.cj.jdbc.Driver"
}

# ===============================
# 🔹 Lire en streaming depuis Kafka
# ===============================
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", "finance-topic") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

# Transformation JSON -> colonnes
df_parsed = df_kafka.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp", col("timestamp").cast(TimestampType()))

# ===============================
# 🔹 Calcul KPI financiers avec fenêtres temporelles
# ===============================
# Retour journalier : (Close - Open)/Open
df_with_return = df_parsed.withColumn("daily_return", (col("close") - col("open")) / col("open"))

# Agrégation par fenêtre temporelle de 5 minutes pour calculer les KPIs
df_kpi = df_with_return \
    .withWatermark("timestamp", "10 minutes") \
    .groupBy(
        window(col("timestamp"), "5 minutes", "1 minute"),
        col("symbol")
    ) \
    .agg(
        avg("close").alias("avg_close"),
        stddev("daily_return").alias("volatility"),
        avg("daily_return").alias("avg_return"),
        count("*").alias("count")
    ) \
    .select(
        col("symbol"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("avg_close"),
        col("volatility"),
        col("avg_return"),
        col("count")
    ) \
    .withColumn("calculation_time", current_timestamp())

# ===============================
# 🔹 Fonction pour écrire dans MySQL
# ===============================
def write_raw_to_mysql(batch_df, batch_id):
    """Écrit les données brutes dans MySQL"""
    if batch_df.isEmpty():
        return
    
    try:
        # Configuration JDBC pour MySQL
        batch_df.write \
            .format("jdbc") \
            .option("url", MYSQL_CONFIG["url"]) \
            .option("dbtable", "stock_history") \
            .option("user", MYSQL_CONFIG["user"]) \
            .option("password", MYSQL_CONFIG["password"]) \
            .option("driver", MYSQL_CONFIG["driver"]) \
            .mode("append") \
            .save()
        
        print(f"✅ Batch {batch_id}: {batch_df.count()} lignes écrites dans stock_history")
    except Exception as e:
        print(f"❌ Erreur lors de l'écriture du batch {batch_id}: {e}")

def write_kpi_to_mysql(batch_df, batch_id):
    """Écrit les KPIs dans MySQL"""
    if batch_df.isEmpty():
        return
    
    try:
        # Configuration JDBC pour MySQL
        batch_df.write \
            .format("jdbc") \
            .option("url", MYSQL_CONFIG["url"]) \
            .option("dbtable", "stock_kpi") \
            .option("user", MYSQL_CONFIG["user"]) \
            .option("password", MYSQL_CONFIG["password"]) \
            .option("driver", MYSQL_CONFIG["driver"]) \
            .mode("append") \
            .save()
        
        print(f"✅ Batch {batch_id}: {batch_df.count()} lignes écrites dans stock_kpi")
    except Exception as e:
        print(f"❌ Erreur lors de l'écriture du batch {batch_id}: {e}")

# ===============================
# 🔹 Création des tables MySQL si pas existantes
# ===============================
def create_mysql_tables():
    """Crée les tables MySQL si elles n'existent pas"""
    try:
        conn = mysql.connector.connect(
            host="host.docker.internal",  # ou "localhost" si hors Docker
            port=3306,
            database="risk_db",
            user="root",
            password="",
            charset='utf8mb4',
            collation='utf8mb4_unicode_ci'
        )
        
        cursor = conn.cursor()
        
        # Table stock_history
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS stock_history (
            id INT AUTO_INCREMENT PRIMARY KEY,
            symbol VARCHAR(10),
            timestamp DATETIME,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            volume BIGINT,
            shortName VARCHAR(255),
            sector VARCHAR(100),
            industry VARCHAR(100),
            marketCap DOUBLE,
            beta DOUBLE,
            debtToEquity DOUBLE,
            dividendYield DOUBLE,
            country VARCHAR(50),
            currency VARCHAR(10),
            exchange VARCHAR(50),
            INDEX idx_symbol (symbol),
            INDEX idx_timestamp (timestamp),
            INDEX idx_symbol_timestamp (symbol, timestamp)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
        """)
        
        # Table stock_kpi
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS stock_kpi (
            id INT AUTO_INCREMENT PRIMARY KEY,
            symbol VARCHAR(10),
            window_start DATETIME,
            window_end DATETIME,
            avg_close DOUBLE,
            volatility DOUBLE,
            avg_return DOUBLE,
            count INT,
            calculation_time DATETIME,
            INDEX idx_symbol (symbol),
            INDEX idx_calc_time (calculation_time),
            INDEX idx_symbol_window (symbol, window_start)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
        """)
        
        conn.commit()
        cursor.close()
        conn.close()
        print("✅ Tables MySQL créées avec succès")
        
    except Error as e:
        print(f"❌ Erreur lors de la création des tables MySQL: {e}")
    except Exception as e:
        print(f"⚠️ Erreur inattendue: {e}")

# Créer les tables avant de démarrer le streaming
create_mysql_tables()

# ===============================
# 🔹 Streaming : écrire les données brutes et KPI dans MySQL
# ===============================
query_raw = df_parsed.writeStream \
    .foreachBatch(write_raw_to_mysql) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/spark-checkpoint/raw") \
    .trigger(processingTime='10 seconds') \
    .start()

query_kpi = df_kpi.writeStream \
    .foreachBatch(write_kpi_to_mysql) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/spark-checkpoint/kpi") \
    .trigger(processingTime='10 seconds') \
    .start()

print("🚀 Streaming démarré. En attente de données Kafka...")
print(f"📊 Connexion MySQL: {MYSQL_CONFIG['url']}")
print(f"📈 Topics Kafka: finance-topic")
print(f"⏱️  Fenêtre d'agrégation: 5 minutes (glissante de 1 minute)")

# Attendre les deux queries
try:
    query_raw.awaitTermination()
    query_kpi.awaitTermination()
except KeyboardInterrupt:
    print("\n⚠️ Arrêt du streaming...")
    query_raw.stop()
    query_kpi.stop()
    spark.stop()
    print("✅ Streaming arrêté proprement")