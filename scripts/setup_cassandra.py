from gevent import monkey
monkey.patch_all()

from cassandra.cluster import Cluster
from cassandra.io.geventreactor import GeventConnection

cluster = Cluster(
    ["127.0.0.1"],
    port=9042,
    connection_class=GeventConnection,
)
session = cluster.connect()

# Créer le Keyspace
print("Création du Keyspace 'ecommerce' (RF=1 pour test local)...")
session.execute("""
    CREATE KEYSPACE IF NOT EXISTS ecommerce 
    WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}
""")
session.set_keyspace('ecommerce')

# Créer les tables
print("Création de la table 'user_interactions'...")
session.execute("""
    CREATE TABLE IF NOT EXISTS user_interactions (
        user_id       UUID,
        event_ts      TIMESTAMP,
        event_id      UUID,
        product_id    UUID,
        session_id    UUID,
        event_type    TEXT,
        order_id      UUID,
        ingestion_ts  TIMESTAMP,
        PRIMARY KEY ((user_id), event_ts, event_id)
    ) WITH CLUSTERING ORDER BY (event_ts DESC)
""")

print("Création de la table 'product_interactions'...")
session.execute("""
    CREATE TABLE IF NOT EXISTS product_interactions (
        product_id    UUID,
        event_ts      TIMESTAMP,
        event_id      UUID,
        user_id       UUID,
        session_id    UUID,
        event_type    TEXT,
        order_id      UUID,
        ingestion_ts  TIMESTAMP,
        PRIMARY KEY ((product_id), event_ts, event_id)
    ) WITH CLUSTERING ORDER BY (event_ts DESC)
""")

print("Schéma Cassandra créé avec succès dans le keyspace 'ecommerce' !")
cluster.shutdown()