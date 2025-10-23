import psycopg
import sys

# ===============================
# ⚙️ CONFIGURATION
# ===============================
DB_HOST = "localhost"
DB_PORT = 5432
DB_NAME = "risk_db"
DB_USER = "admin"
DB_PASSWORD = "abdellah"

print("=" * 60)
print("🔗 TEST DE CONNEXION POSTGRESQL")
print("=" * 60)
print(f"\n📊 Configuration:")
print(f"   Host     : {DB_HOST}")
print(f"   Port     : {DB_PORT}")
print(f"   Database : {DB_NAME}")
print(f"   User     : {DB_USER}")
print(f"   Password : {'*' * len(DB_PASSWORD)}")
print("\n" + "-" * 60)

# ===============================
# Tester la connexion
# ===============================
try:
    print(f"🔄 Tentative de connexion...")
    
    with psycopg.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=5
    ) as conn:
        print("✅ Connexion réussie à PostgreSQL avec psycopg3 !")
        
        with conn.cursor() as cursor:
            # Test 1: Version PostgreSQL
            cursor.execute("SELECT version();")
            version = cursor.fetchone()[0]
            print(f"\n🐘 PostgreSQL Version:")
            print(f"   {version[:70]}...")
            
            # Test 2: Informations de connexion
            cursor.execute("""
                SELECT 
                    current_database() as database,
                    current_user as user,
                    inet_server_addr() as server_ip,
                    inet_server_port() as server_port
            """)
            info = cursor.fetchone()
            print(f"\n📊 Informations de connexion:")
            print(f"   Base de données : {info[0]}")
            print(f"   Utilisateur     : {info[1]}")
            print(f"   IP serveur      : {info[2]}")
            print(f"   Port serveur    : {info[3]}")
            
            # Test 3: Lister les tables existantes
            cursor.execute("""
                SELECT table_name 
                FROM information_schema.tables 
                WHERE table_schema = 'public'
                ORDER BY table_name
            """)
            tables = cursor.fetchall()
            
            if tables:
                print(f"\n📋 Tables existantes ({len(tables)}):")
                for table in tables:
                    print(f"   • {table[0]}")
            else:
                print(f"\n⚠️  Aucune table n'existe encore dans la base de données")
                print(f"   Exécutez: python create_database.py")
            
            # Test 4: Test d'écriture
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS test_connection (
                    id SERIAL PRIMARY KEY,
                    message TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)
            cursor.execute(
                "INSERT INTO test_connection (message) VALUES (%s) RETURNING id, created_at;",
                ("Test de connexion réussi !",)
            )
            test_id, created_at = cursor.fetchone()
            print(f"\n✅ Test d'écriture:")
            print(f"   ID créé : {test_id}")
            print(f"   Date    : {created_at}")
            
            # Nettoyer
            cursor.execute("DROP TABLE test_connection;")
            conn.commit()
            print(f"   🧹 Table de test supprimée")
    
    print("\n" + "=" * 60)
    print("🎉 TOUS LES TESTS SONT RÉUSSIS !")
    print("=" * 60)
    print("\n✅ Votre configuration fonctionne parfaitement")
    print("✅ Vous pouvez maintenant créer vos tables")
    print("\n🚀 Prochaine étape:")
    print("   python create_database.py")
    print()
    sys.exit(0)

except psycopg.OperationalError as e:
    error_msg = str(e)
    print(f"\n❌ Erreur de connexion opérationnelle:")
    print(f"   {error_msg}")
    print("\n" + "=" * 60)
    print("💡 SOLUTIONS POSSIBLES:")
    print("=" * 60)
    
    if "password authentication failed" in error_msg or "authentification" in error_msg:
        print("\n🔐 Problème d'authentification:")
        print("   Le mot de passe est incorrect ou l'utilisateur n'existe pas")
        print("\n   Solution 1 - Changer le mot de passe de l'utilisateur:")
        print(f"   docker-compose exec postgres psql -U postgres -c \"ALTER USER {DB_USER} WITH PASSWORD '{DB_PASSWORD}';\"")
        print("\n   Solution 2 - Créer l'utilisateur:")
        print("   docker-compose exec postgres psql -U postgres << 'EOF'")
        print(f"   DROP USER IF EXISTS {DB_USER};")
        print(f"   CREATE USER {DB_USER} WITH PASSWORD '{DB_PASSWORD}' SUPERUSER;")
        print(f"   CREATE DATABASE {DB_NAME} OWNER {DB_USER};")
        print("   EOF")
    
    elif "Connection refused" in error_msg or "could not connect" in error_msg:
        print("\n🔌 PostgreSQL n'est pas accessible:")
        print("   1. Vérifier que Docker est démarré:")
        print("      docker-compose ps postgres")
        print("\n   2. Vérifier les logs:")
        print("      docker-compose logs postgres | tail -20")
        print("\n   3. Redémarrer PostgreSQL:")
        print("      docker-compose restart postgres")
    
    elif "does not exist" in error_msg:
        print(f"\n🗄️  La base de données '{DB_NAME}' n'existe pas:")
        print("   Créez-la avec:")
        print(f"   docker-compose exec postgres psql -U {DB_USER} -c \"CREATE DATABASE {DB_NAME};\"")
    
    else:
        print("\n   Vérifiez la configuration dans docker-compose.yml")
        print("   et le fichier pg_hba.conf")
    
    sys.exit(1)

except psycopg.Error as e:
    print(f"\n❌ Erreur PostgreSQL:")
    print(f"   {e}")
    sys.exit(1)

except Exception as e:
    print(f"\n❌ Erreur inattendue:")
    print(f"   Type: {type(e).__name__}")
    print(f"   Message: {e}")
    sys.exit(1)