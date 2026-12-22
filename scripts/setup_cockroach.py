import psycopg2

print("Connexion à CockroachDB (postgres par défaut)...")
conn = psycopg2.connect(
    host="localhost",
    port=26257,
    user="root",
    password="",
    database="postgres"
)
cur = conn.cursor()

print("Création de la base de données 'ecommerce'...")
cur.execute("CREATE DATABASE IF NOT EXISTS ecommerce;")
conn.commit()
cur.close()
conn.close()

# ===================== RECONNEXION SUR ecommerce =====================
print("Reconnexion sur la base 'ecommerce'...")
conn = psycopg2.connect(
    host="localhost",
    port=26257,
    user="root",
    password="",
    database="ecommerce"
)
cur = conn.cursor()

print("Création des tables (identifiants en TEXT)...")

cur.execute("""
    CREATE TABLE IF NOT EXISTS customers (
        user_id        TEXT PRIMARY KEY,
        date_inscription TIMESTAMP NOT NULL,
        ville          TEXT,
        segment        TEXT
    )
""")

cur.execute("""
    CREATE TABLE IF NOT EXISTS products (
        product_id     TEXT PRIMARY KEY,
        categorie      TEXT,
        prix           DECIMAL(10,2) NOT NULL
    )
""")

cur.execute("""
    CREATE TABLE IF NOT EXISTS orders (
        order_id       TEXT PRIMARY KEY,
        user_id        TEXT NOT NULL REFERENCES customers(user_id),
        montant        DECIMAL(10,2) NOT NULL,
        statut         TEXT CHECK (statut IN ('payee','rembourse','annulee')),
        date_commande  TIMESTAMP NOT NULL,
        nb_articles    INT NOT NULL
    )
""")

cur.execute("""
    CREATE TABLE IF NOT EXISTS order_lines (
        order_id       TEXT NOT NULL REFERENCES orders(order_id),
        product_id     TEXT NOT NULL REFERENCES products(product_id),
        quantite       INT NOT NULL,
        prix_unitaire  DECIMAL(10,2) NOT NULL,
        PRIMARY KEY (order_id, product_id)
    )
""")

cur.execute("""
    CREATE TABLE IF NOT EXISTS payments (
        payment_id     TEXT PRIMARY KEY,
        order_id       TEXT NOT NULL REFERENCES orders(order_id),
        montant        DECIMAL(10,2) NOT NULL,
        statut         TEXT CHECK (statut IN ('valide','invalide','rembourse')),
        moyen          TEXT,
        date_paiement  TIMESTAMP NOT NULL
    )
""")

conn.commit()
print("Schéma CockroachDB créé avec succès dans la base 'ecommerce' !")
cur.close()
conn.close()