import psycopg

# ===============================
# ⚙️ CONFIGURATION
# ===============================
DB_HOST = "postgres"
DB_PORT = 5432
DB_NAME = "risk_db"
DB_USER = "admin"
DB_PASSWORD = "admin"

# ===============================
# Tester la connexion
# ===============================
try:
    # psycopg3 utilise 'with' pour gérer la connexion automatiquement
    with psycopg.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    ) as conn:
        print("✅ Connexion réussie à PostgreSQL avec psycopg3 !")
except Exception as e:
    print("❌ Échec de la connexion :")
    print(e)
