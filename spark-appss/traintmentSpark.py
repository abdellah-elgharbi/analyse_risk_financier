from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import psycopg2
import time

# =====================================
# Spark Session
# =====================================
spark = SparkSession.builder \
    .appName("RiskPipeline") \
    .master("local[*]")\
    .config("spark.jars", "/opt/spark/jars/postgresql-42.6.0.jar") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# =====================================
# Nettoyage des checkpoints
# =====================================
import shutil
import os

checkpoint_dirs = [
    "/tmp/checkpoints/yahoo1",
    "/tmp/checkpoints/fred1",
    "/tmp/checkpoints/risk_metrics"
]

for checkpoint_dir in checkpoint_dirs:
    if os.path.exists(checkpoint_dir):
        shutil.rmtree(checkpoint_dir)
        print(f"🗑️  Checkpoint supprimé: {checkpoint_dir}")

print("✅ Checkpoints nettoyés - démarrage propre")

# =====================================
# Configuration PostgreSQL et Kafka
# =====================================
POSTGRES_URL = "jdbc:postgresql://postgres:5432/risk_db"
POSTGRES_USER = "admin"
POSTGRES_PASSWORD = "admin"
KAFKA_BROKER = "kafka:29092"

# =====================================
# Fonction pour créer les tables
# =====================================
def create_tables():
    conn = psycopg2.connect(
        host="postgres",
        dbname="risk_db",
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )
    cursor = conn.cursor()
    
    # Table raw_data_yahoo
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS raw_data_yahoo1 (
        ticker TEXT,
        date DATE,
        open DOUBLE PRECISION,
        high DOUBLE PRECISION,
        low DOUBLE PRECISION,
        close DOUBLE PRECISION,
        adj_close DOUBLE PRECISION,
        volume BIGINT,
        timestamp TIMESTAMP
    );
    """)
    
    # Table risk_metrics
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS risk_metrics1 (
        asset_type TEXT,
        ticker_symbol TEXT,
        start_time TIMESTAMP,
        end_time TIMESTAMP,
        volatility DOUBLE PRECISION,
        var_5 DOUBLE PRECISION,
        drawdown DOUBLE PRECISION,
        sharpe_ratio DOUBLE PRECISION,
        beta DOUBLE PRECISION
    );
    """)
    
    conn.commit()
    cursor.close()
    conn.close()
    print("✅ Tables créées ou existantes vérifiées avec succès.")

create_tables()

# =====================================
# Schémas
# =====================================
schema_yahoo = StructType([
    StructField("ticker", StringType(), True),
    StructField("date", StringType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("adj_close", DoubleType(), True),
    StructField("volume", LongType(), True)
])

# =====================================
# Lecture du flux Kafka Yahoo
# =====================================
df_yahoo_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", "financial-stocks1") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

df_yahoo = df_yahoo_raw.selectExpr("CAST(value AS STRING) as json") \
    .select(from_json(col("json"), schema_yahoo).alias("data")) \
    .select("data.*") \
    .withColumn("date", to_date("date", "yyyy-MM-dd")) \
    .withColumn("timestamp", current_timestamp())

# =====================================
# Fonction d'écriture vers PostgreSQL
# =====================================
def write_to_postgres(df, table_name):
    print(f"\n{'='*60}")
    print(f"📊 INSERTION DANS LA TABLE: {table_name}")
    print(f"{'='*60}")
    print(f"Nombre de lignes à insérer: {df.count()}")
    print(f"\n🔍 APERÇU DES DONNÉES:")
    df.show(truncate=False)
    print(f"\n📋 SCHÉMA:")
    df.printSchema()
    
    if df.count() > 0:
        print(f"\n💾 Écriture dans PostgreSQL...")
        df.write \
          .format("jdbc") \
          .option("url", POSTGRES_URL) \
          .option("dbtable", table_name) \
          .option("user", POSTGRES_USER) \
          .option("password", POSTGRES_PASSWORD) \
          .mode("append") \
          .save()
        print(f"✅ {df.count()} lignes insérées avec succès dans {table_name}!")
    else:
        print(f"⚠️  Aucune donnée à insérer dans {table_name}")
    print(f"{'='*60}\n")

# =====================================
# Écriture des données brutes Yahoo
# =====================================
df_yahoo.writeStream \
    .foreachBatch(lambda df, _: write_to_postgres(df, "raw_data_yahoo1")) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/checkpoints/yahoo1") \
    .start()

print("✅ Stream d'écriture des données brutes démarré")

# =====================================
# Fonction pour calculer les métriques depuis PostgreSQL
# =====================================
def calculate_risk_metrics():
    """
    Calcule les métriques de risque à partir des données dans PostgreSQL
    """
    print("\n" + "="*60)
    print("📈 CALCUL DES MÉTRIQUES DE RISQUE DEPUIS POSTGRESQL")
    print("="*60)
    
    # Lire les données depuis PostgreSQL
    df_postgres = spark.read \
        .format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", "raw_data_yahoo1") \
        .option("user", POSTGRES_USER) \
        .option("password", POSTGRES_PASSWORD) \
        .load()
    
    row_count = df_postgres.count()
    print(f"📊 Nombre de lignes lues depuis PostgreSQL: {row_count}")
    
    if row_count == 0:
        print("⚠️  Aucune donnée disponible pour calculer les métriques")
        return
    
    # Calculer les métriques de risque par ticker et par jour
    df_risk_metrics = df_postgres \
        .withColumn("date_day", to_date("timestamp")) \
        .groupBy("ticker", "date_day") \
        .agg(
            stddev("close").alias("volatility"),
            expr("percentile_approx(close, 0.05)").alias("var_5"),
            (max("close") - min("close")).alias("drawdown"),
            min("timestamp").alias("start_time"),
            max("timestamp").alias("end_time")
        ) \
        .withColumn("asset_type", lit("STOCK")) \
        .withColumn("ticker_symbol", col("ticker")) \
        .withColumn("sharpe_ratio", lit(None).cast("double")) \
        .withColumn("beta", lit(None).cast("double")) \
        .select(
            "asset_type",
            "ticker_symbol",
            "start_time",
            "end_time",
            "volatility",
            "var_5",
            "drawdown",
            "sharpe_ratio",
            "beta"
        )
    
    # Écrire les métriques dans PostgreSQL
    write_to_postgres(df_risk_metrics, "risk_metrics1")

# =====================================
# Boucle pour calculer les métriques périodiquement
# =====================================
print("\n🔄 Démarrage du calcul périodique des métriques (toutes les 30 secondes)")

try:
    while True:
        time.sleep(30)  # Attendre 30 secondes entre chaque calcul
        calculate_risk_metrics()
except KeyboardInterrupt:
    print("\n⛔ Arrêt du pipeline demandé")
    spark.stop()