from gevent import monkey
monkey.patch_all()

import os
import time
from uuid import UUID

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.io.geventreactor import GeventConnection

DATA_PATH = "donnees_brutes/"
PG_PAGE_SIZE = 5000        # lignes par INSERT multi-valeurs (CockroachDB)
CASS_CONCURRENCY = 100     # requêtes Cassandra en parallèle
CASS_CHUNK = 20000         # lignes envoyées par lot à Cassandra

# Supprime les contraintes CHECK portant sur "statut" (orders, payments)
# pour que les valeurs du CSV (remboursee, en_attente, valide...) soient acceptées.
RELAX_STATUT_CHECKS = True

t_start = time.perf_counter()
print("🚀 Début de l'ingestion complète\n")


# ===================== OUTILS =====================
def to_rows(df, cols):
    """DataFrame -> liste de tuples Python natifs (NaN -> None), compatible psycopg2."""
    sub = df[cols].astype(object)
    sub = sub.where(df[cols].notna(), None)
    return [tuple(r) for r in sub.values.tolist()]


def drop_statut_checks(conn, cur, table):
    """Supprime les contraintes CHECK qui mentionnent la colonne statut."""
    conn.commit()
    cur.execute(f"SHOW CONSTRAINTS FROM {table}")
    names = [d[0] for d in cur.description]
    for row in cur.fetchall():
        r = dict(zip(names, row))
        if r["constraint_type"] == "CHECK" and "statut" in str(r["details"]):
            cur.execute(f'ALTER TABLE {table} DROP CONSTRAINT "{r["constraint_name"]}"')
            print(f"   🔧 Contrainte supprimée sur {table}: {r['constraint_name']}")
    conn.commit()


def not_null_columns(conn, cur, table):
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = %s AND is_nullable = 'NO'",
        (table,),
    )
    cols = {r[0] for r in cur.fetchall()}
    conn.commit()
    return cols


def insert_chunk(conn, cur, sql_batch, chunk, rejets):
    """
    Tente l'insertion du lot entier. En cas d'erreur, coupe le lot en deux
    et recommence (dichotomie) : seules les vraies lignes fautives sont isolées,
    sans rejouer tout le lot ligne par ligne.
    """
    try:
        execute_values(cur, sql_batch, chunk, page_size=len(chunk))
        conn.commit()
    except psycopg2.Error as e:
        conn.rollback()
        if len(chunk) == 1:
            rejets.append(chunk[0] + (str(e).strip().splitlines()[0],))
            return
        mid = len(chunk) // 2
        insert_chunk(conn, cur, sql_batch, chunk[:mid], rejets)
        insert_chunk(conn, cur, sql_batch, chunk[mid:], rejets)


def existing_keys(conn, cur, table, col):
    """Ensemble des clés déjà présentes en base (pour vérifier les clés étrangères en mémoire)."""
    cur.execute(f"SELECT {col} FROM {table}")
    keys = {r[0] for r in cur.fetchall()}
    conn.commit()
    return keys


def pg_insert(conn, cur, table, cols, conflict, df, fks=None):
    """
    Insertion par lots (INSERT multi-valeurs, ON CONFLICT DO NOTHING).
    - Les lignes avec NULL dans une colonne NOT NULL sont écartées d'emblée.
    - Les autres refus (clé étrangère, etc.) sont isolés par dichotomie.
    Toutes les lignes refusées vont dans rejets_<table>.csv.
    """
    t0 = time.perf_counter()
    rows = to_rows(df, cols)
    rejets = []

    required = [i for i, c in enumerate(cols) if c in not_null_columns(conn, cur, table)]
    fk_idx = [(cols.index(c), c, vals) for c, vals in (fks or {}).items()]
    valid = []
    for r in rows:
        if any(r[i] is None for i in required):
            rejets.append(r + ("valeur NULL dans une colonne NOT NULL",))
            continue
        bad = next((c for i, c, vals in fk_idx if r[i] is not None and r[i] not in vals), None)
        if bad:
            rejets.append(r + (f"{bad} absent de la table parente",))
        else:
            valid.append(r)

    sql_batch = (
        f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s "
        f"ON CONFLICT ({conflict}) DO NOTHING"
    )
    for i in range(0, len(valid), PG_PAGE_SIZE):
        insert_chunk(conn, cur, sql_batch, valid[i:i + PG_PAGE_SIZE], rejets)

    msg = f"   ✔ {table}: {len(rows) - len(rejets)}/{len(rows)} lignes en {time.perf_counter() - t0:.1f}s"
    if rejets:
        path = f"rejets_{table}.csv"
        pd.DataFrame(rejets, columns=cols + ["erreur"]).to_csv(path, index=False)
        msg += f"  ⚠️ {len(rejets)} rejetées -> {path}"
    print(msg)


# ===================== CONNEXIONS =====================
print("🔌 Connexion à Cassandra...")
cluster = Cluster(
    ["127.0.0.1"],
    port=9042,
    connection_class=GeventConnection,
)
cassandra = cluster.connect("ecommerce")

print("🔌 Connexion à CockroachDB...")
cockroach = psycopg2.connect(
    host="localhost",
    port=26257,
    user="root",
    password="",
    database="ecommerce",
)
cockroach.autocommit = False
cur = cockroach.cursor()

if RELAX_STATUT_CHECKS:
    print("\n🔧 Assouplissement des contraintes CHECK sur statut...")
    drop_statut_checks(cockroach, cur, "orders")
    drop_statut_checks(cockroach, cur, "payments")

# ===================== 1. CLIENTS & PRODUITS (CockroachDB) =====================
print("\n📥 Ingestion des clients et produits (CockroachDB)...")

clients = pd.read_csv(f"{DATA_PATH}clients.csv")
pg_insert(cockroach, cur, "customers",
          ["user_id", "date_inscription", "ville", "segment"],
          "user_id", clients)

produits = pd.read_csv(f"{DATA_PATH}produits.csv")
pg_insert(cockroach, cur, "products",
          ["product_id", "categorie", "prix"],
          "product_id", produits)
print("✅ Clients et produits ingérés")

# ===================== 2. COMMANDES, LIGNES & PAIEMENTS (CockroachDB) =====================
print("\n📥 Ingestion des commandes et paiements (CockroachDB)...")

commandes = pd.read_csv(f"{DATA_PATH}commandes.csv")
pg_insert(cockroach, cur, "orders",
          ["order_id", "user_id", "montant", "statut", "date_commande", "nb_articles"],
          "order_id", commandes)

order_ids = existing_keys(cockroach, cur, "orders", "order_id")
product_ids = existing_keys(cockroach, cur, "products", "product_id")

lignes = pd.read_csv(f"{DATA_PATH}lignes_commande.csv")
pg_insert(cockroach, cur, "order_lines",
          ["order_id", "product_id", "quantite", "prix_unitaire"],
          "order_id, product_id", lignes,
          fks={"order_id": order_ids, "product_id": product_ids})

paiements = pd.read_csv(f"{DATA_PATH}paiements.csv")
pg_insert(cockroach, cur, "payments",
          ["payment_id", "order_id", "montant", "statut", "moyen", "date_paiement"],
          "payment_id", paiements,
          fks={"order_id": order_ids})
print("✅ Commandes, lignes et paiements ingérés")

cur.close()
cockroach.close()

# ===================== 3. INTERACTIONS (Cassandra) =====================
print("\n📥 Ingestion des interactions (Cassandra)...")

insert_stmt = cassandra.prepare("""
    INSERT INTO user_interactions
        (user_id, event_ts, event_id, product_id, session_id,
         event_type, order_id, ingestion_ts)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
""")

interaction_dir = f"{DATA_PATH}interactions"
interaction_files = sorted(f for f in os.listdir(interaction_dir) if f.endswith(".csv"))
print(f"   Fichiers trouvés : {len(interaction_files)}")

def safe_uuid(v):
    """UUID ou None si la valeur est vide ou invalide."""
    if pd.isna(v):
        return None
    try:
        return UUID(str(v))
    except ValueError:
        return None


def nn(series):
    """Série pandas -> liste Python où NaN/NaT deviennent de vrais None."""
    return [None if pd.isna(x) else x for x in series]


def safe_text(v):
    """Texte nettoyé ou None si la valeur est vide."""
    return None if pd.isna(v) else str(v).strip()


# Convertisseur par colonne selon le type réel dans Cassandra (uuid ou text)
_cols = cluster.metadata.keyspaces["ecommerce"].tables["user_interactions"].columns
CONV = {}
for _name in ["user_id", "event_id", "product_id", "session_id", "order_id"]:
    _type = str(_cols[_name].cql_type)
    CONV[_name] = safe_uuid if _type == "uuid" else safe_text
    print(f"   Colonne {_name}: {_type}")

total_ok, total_err = 0, 0
rejets_interactions = []

for file in interaction_files:
    t0 = time.perf_counter()
    df = pd.read_csv(f"{interaction_dir}/{file}")

    # Conversion tolérante : valeur invalide -> NaT / None
    ts_event = pd.to_datetime(df["event_ts"], errors="coerce")
    ts_ingest = pd.to_datetime(df["ingestion_ts"], errors="coerce")
    uid = df["user_id"].map(CONV["user_id"])
    eid = df["event_id"].map(CONV["event_id"])
    pid = df["product_id"].map(CONV["product_id"])
    sid = df["session_id"].map(CONV["session_id"])
    oid = df["order_id"].map(CONV["order_id"])

    bad = (
        ts_event.isna() | ts_ingest.isna()
        | uid.isna() | eid.isna() | pid.isna() | sid.isna()
        | (df["order_id"].notna() & oid.isna())   # order_id présent mais invalide
    )
    if bad.all():
        raise SystemExit(
            f"❌ Toutes les lignes de {file} sont invalides : vérifie que le type des "
            "colonnes de user_interactions (uuid/text) correspond aux données du CSV."
        )
    if bad.any():
        rej = df[bad].copy()
        rej["fichier"] = file
        rejets_interactions.append(rej)
        print(f"   ⚠️ {bad.sum()} lignes invalides écartées (date ou UUID)")

    keep = ~bad
    params = list(zip(
        uid[keep], ts_event[keep].dt.to_pydatetime(), eid[keep], pid[keep],
        sid[keep], nn(df.loc[keep, "event_type"]), nn(oid[keep]),
        ts_ingest[keep].dt.to_pydatetime(),
    ))

    ok, err = 0, 0
    for i in range(0, len(params), CASS_CHUNK):
        results = execute_concurrent_with_args(
            cassandra,
            insert_stmt,
            params[i:i + CASS_CHUNK],
            concurrency=CASS_CONCURRENCY,
            raise_on_first_error=False,
        )
        for success, result in results:
            if success:
                ok += 1
            else:
                err += 1
                if err <= 3:
                    print(f"   ⚠️ Erreur : {result}")

    total_ok += ok
    total_err += err
    print(f"   → {file}: {ok} ok, {err} erreurs en {time.perf_counter() - t0:.1f}s")

if rejets_interactions:
    pd.concat(rejets_interactions).to_csv("rejets_interactions.csv", index=False)
    print(f"   ⚠️ {sum(len(r) for r in rejets_interactions)} lignes écartées -> rejets_interactions.csv")

print(f"✅ Interactions ingérées dans Cassandra ({total_ok} ok, {total_err} erreurs)")

# ===================== FERMETURE =====================
cluster.shutdown()
print(f"\n🏁 Ingestion complète terminée en {time.perf_counter() - t_start:.1f}s")
