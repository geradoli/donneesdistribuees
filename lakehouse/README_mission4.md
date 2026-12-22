# Mission 4 — Traitement batch avec Apache Spark

Ce README contient les scripts de la mission 4 (mêmes fichiers que dans le dossier `lakehouse/`). Ils s'appuient sur le lakehouse de la mission 3 (Silver et Gold déjà construits, lots 1 et 2 passés).

| Exigence du sujet | Script | Preuve produite |
|---|---|---|
| Pipeline DataFrame/SQL, ≥ 3 indicateurs, pas de double comptage d'un paiement réémis | `10_batch_indicateurs.py` | tables `gold/batch_*`, contrôles console |
| `explain()`, Spark UI, transformations/actions/shuffles/jointures | `11_plans_explain.py` | `resultats/plans/*.txt` + captures Spark UI |
| Optimisation de jointure + équivalence des résultats | `12_bench_jointures.py` | `resultats/bench_jointures.csv` |
| Stratégie de traitement du skew | `13_bench_skew.py` | `resultats/bench_skew.csv` |
| Scalabilité (≥ 2 volumes batch) | `14_bench_scalabilite.py` | `resultats/bench_scalabilite.csv` |

## 1. Prérequis
- Mission 3 exécutée (`lake/silver/*` et `lake/gold/*` existent), même venv que pour la mission 3.
- Aucun nouveau paquet : `pyspark` + `delta-spark` suffisent (les métriques sont lues via l'API REST de la Spark UI, avec `urllib`).
- Pour des mesures significatives, régénérez un volume plus grand que 0.01 (voir §3).

## 2. Exécution, étape par étape
Depuis le dossier `lakehouse/`, venv activé :
```bash
python 10_batch_indicateurs.py          # 1. tables analytiques + contrôles
python 11_plans_explain.py --pause      # 2. plans ; la pause laisse la Spark UI ouverte sur http://localhost:4040
python 12_bench_jointures.py            # 3. benchmark jointures (3 variantes x 3 mesures)
python 13_bench_skew.py                 # 4. skew : mesure puis corrections
python 14_bench_scalabilite.py          # 5. scalabilité (3 volumes)
```
Les CSV sont écrits dans `./resultats/` (variable `RESULTS_PATH`). `environnement.json` consigne la machine et la version de Spark à joindre au rapport.

## 3. Volumes
À 0.01 (≈ 50 000 interactions) les durées sont de l'ordre de la seconde et dominées par le démarrage des tâches : les écarts sont du bruit. Pour le rapport, passez à 0.2 ou 0.5 si votre machine le permet, et **indiquez le volume réellement traité** :
```bash
# nouvelle génération + pipeline mission 3 dans un lac séparé
python generer_donnees_projet.py --echelle 0.2 --graine 42 --sortie donnees_e02
LAKE_PATH=./lake_e02 RAW_PATH=./donnees_e02 python 01_bronze.py --batch-id 1 --date-to 2026-11-01
LAKE_PATH=./lake_e02 python 02_silver.py --batch-id 1 && LAKE_PATH=./lake_e02 python 03_gold.py
LAKE_PATH=./lake_e02 RAW_PATH=./donnees_e02 python 01_bronze.py --batch-id 2 --date-from 2026-11-01 --no-reference
LAKE_PATH=./lake_e02 python 02_silver.py --batch-id 2 && LAKE_PATH=./lake_e02 python 03_gold.py
# puis les scripts 10 à 14 avec LAKE_PATH=./lake_e02 RESULTS_PATH=./resultats_e02
LAKE_PATH=./lake_e02 RESULTS_PATH=./resultats_e02 python 14_bench_scalabilite.py --label echelle0.2
```
Sous PowerShell : `$env:LAKE_PATH="./lake_e02"` avant la commande. Le script 14 fait varier le volume par la date d'arrêt ; relancer avec deux échelles (0.05 et 0.2) donne une seconde dimension de scalabilité.

## 4. Méthodologie de mesure
- Durée : `df.write.format("noop")` exécute tout le plan sans coût d'écriture disque ; on mesure `perf_counter`.
- Une exécution de chauffe non comptée (JVM, cache de fichiers), puis **3 mesures, médiane retenue** (les 3 durées sont dans `durees_s`).
- Shuffle read/write, nombre de stages et tâches : API REST de la Spark UI, sommés sur les stages du run.
- Skew : sur le stage qui lit le plus de shuffle, `rec_ratio` = max/médiane du nombre d'enregistrements lus par tâche, `task_ratio` = max/médiane des durées (1 = équilibré).
- **AQE désactivé** dans les configurations de référence : sinon Spark 3.5 remplace de lui-même un sort-merge par un broadcast et corrige le skew, ce qui fausserait la comparaison. L'AQE est testé séparément comme stratégie de correction.
- Équivalence : résultats triés comparés exactement (montants arrondis à 2 décimales).

## 5. Ce qu'il faut observer et analyser dans le rapport
1. **Script 10** : la somme « naïve » des paiements est supérieure à la somme dédupliquée (surcomptage évité) ; le CA batch égale le CA Gold de la mission 3.
2. **Script 11** : le plan de référence contient 2 `Exchange` + 2 `Sort` par `SortMergeJoin` ; le plan optimisé contient `BroadcastHashJoin` et un seul shuffle (l'agrégation). `rank()` provoque un `Exchange SinglePartition`.
3. **Script 12** : comparer durée, `shuffle_read_mb`, `n_stages` et plan. Le gain du broadcast vient de la suppression du shuffle du gros côté. S'il est faible au petit volume, le dire.
4. **Script 13** : le jeu déséquilibré a un `rec_ratio` élevé (une tâche lit ~40 % des lignes). Comparer l'effet du salage (réplique la dimension ×8, coût mémoire), de l'AQE (automatique mais dépend des seuils) et du broadcast (le plus simple si la dimension est petite).
5. **Script 14** : durée et débit (`debit_lignes_s`) selon le volume ; à discuter : croissance linéaire ou non, surcoût fixe de démarrage, goulot (CPU, mémoire, nombre de partitions de shuffle `SHUFFLE_PARTITIONS`).

**Captures Spark UI à joindre** (http://localhost:4040 pendant `11 --pause`) : onglet *SQL / DataFrame* (graphe du plan, une capture référence et une optimisée), onglet *Stages* (shuffle read/write, distribution des durées de tâches).

## 6. Modèle de tableau pour le rapport
| Test | Volume | Variante | Durée médiane (s) | Shuffle read (Mo) | Stages | Ratio max/médiane |
|---|---|---|---|---|---|---|
| Jointures | … | sort-merge / shuffled hash / broadcast | | | | |
| Skew | … | équilibré / skew / AQE / salage / broadcast | | | | |
| Scalabilité | … | volume 1 / 2 / 3 | | | | |

## 7. Limites à annoncer
- Exécution en mode `local[*]`, un seul nœud : le shuffle ne traverse pas le réseau, l'effet réel d'un shuffle en cluster est donc sous-estimé.
- Les durées de petits volumes sont bruitées ; les seuils AQE sont abaissés pour déclencher la correction du skew et sont à adapter au volume.
- Le jeu déséquilibré est reproduit à partir du Silver (graine fixée) et non régénéré avec `--skew` du kit ; les deux approches sont équivalentes pour l'analyse, la première évitant de reconstruire un second lakehouse.
- Les scripts n'ont pas pu être exécutés dans l'environnement de rédaction : vérifiez les sorties avant de les interpréter.

---

# Scripts

## `m4_common.py`

Utilitaires partagés (indicateurs, mesure, médiane, export).

```python
"""Utilitaires Mission 4 : lecture, indicateurs, mesure (durée + métriques Spark UI), médiane, export CSV."""
import contextlib, csv, io, json, os, platform, statistics, time, urllib.request
from pyspark.sql import Window, functions as F
from config import p

OUT = os.environ.get("RESULTS_PATH", "./resultats")
os.makedirs(f"{OUT}/plans", exist_ok=True)

# Configurations de référence (AQE désactivé pour que le plan physique soit celui que l'on analyse)
CONF_REF = {"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1",
            "spark.sql.join.preferSortMergeJoin": "true"}


def rd(spark, layer, table):
    return spark.read.format("delta").load(p(layer, table))


# ------------------------------------------------------------------ indicateurs métier (Spark DataFrame)
def indicators(spark, date_to=None):
    """3 indicateurs : CA des commandes payées, nombre de commandes, popularité des produits.

    date_to (exclu) permet de faire varier le volume de données traité (test de scalabilité).
    """
    cmd, pay, ev, lig, prod = (rd(spark, "silver", t) for t in
                               ["commandes", "paiements", "interactions", "lignes_commande", "produits"])
    if date_to:
        cmd = cmd.filter(F.col("order_date") < date_to)
        pay = pay.filter(F.col("payment_date") < date_to)
        ev = ev.filter(F.col("event_date") < date_to)
    # Un paiement réémis a le même payment_id : on déduplique AVANT d'agréger (jamais compté deux fois)
    pay_ok = pay.dropDuplicates(["payment_id"]).filter(F.col("statut") == "valide")
    paid = pay_ok.groupBy("order_id").agg(F.sum("montant").alias("paid_amount"))
    cmd_paid = cmd.filter(F.col("statut") == "payee").join(paid, "order_id")

    ca_jour = cmd_paid.groupBy("order_date").agg(
        F.count("*").alias("nb_commandes_payees"), F.round(F.sum("paid_amount"), 2).alias("ca_paye"))
    cmd_statut = cmd.groupBy("order_date", "statut").agg(F.count("*").alias("nb_commandes"))

    vol = ev.groupBy("product_id").agg(
        *[F.sum((F.col("event_type") == k).cast("int")).alias(c)
          for k, c in [("view", "nb_vues"), ("add_to_cart", "nb_paniers"), ("purchase", "nb_achats")]])
    qty = (lig.join(cmd_paid.select("order_id"), "order_id").groupBy("product_id")
              .agg(F.sum("quantite").alias("quantite_vendue"),
                   F.round(F.sum(F.col("quantite") * F.col("prix_unitaire")), 2).alias("ca_produit")))
    pop = (vol.join(prod.select("product_id", "categorie"), "product_id").join(qty, "product_id", "left")
           .fillna(0, subset=["quantite_vendue", "ca_produit"])
           .withColumn("score_popularite", F.col("nb_vues") + 3 * F.col("nb_paniers") + 5 * F.col("nb_achats"))
           .withColumn("rang", F.rank().over(Window.orderBy(F.desc("score_popularite")))))
    return {"ca_jour": ca_jour, "commandes_statut": cmd_statut, "popularite": pop}


# ------------------------------------------------------------------ mesure
def _ui(spark):
    url = spark.sparkContext.uiWebUrl
    if not url:
        return None
    return f"http://localhost:{url.rsplit(':', 1)[1]}/api/v1/applications/{spark.sparkContext.applicationId}"


def _get(base, path):
    with urllib.request.urlopen(base + path, timeout=15) as r:
        return json.load(r)


def measure(spark, dfs):
    """Exécute entièrement un (ou plusieurs) DataFrame via le sink 'noop' et lit les métriques de l'API Spark UI."""
    dfs = dfs if isinstance(dfs, list) else [dfs]
    m = {k: 0 for k in ["duration_s", "n_stages", "n_tasks", "shuffle_read_mb", "shuffle_write_mb",
                        "task_max_ms", "task_median_ms", "task_ratio", "rec_max", "rec_median", "rec_ratio"]}
    base, first = _ui(spark), -1
    try:
        if base:
            first = max([s["stageId"] for s in _get(base, "/stages")], default=-1)
    except Exception:
        base = None
    t0 = time.perf_counter()
    for d in dfs:
        d.write.format("noop").mode("overwrite").save()
    m["duration_s"] = round(time.perf_counter() - t0, 3)
    if not base:
        return m
    time.sleep(2)                                   # la Spark UI met à jour ses métriques de façon asynchrone
    try:
        stages = [s for s in _get(base, "/stages") if s["stageId"] > first and s["status"] == "COMPLETE"]
        m["n_stages"] = len(stages)
        m["n_tasks"] = sum(s["numCompleteTasks"] for s in stages)
        m["shuffle_read_mb"] = round(sum(s["shuffleReadBytes"] for s in stages) / 1e6, 3)
        m["shuffle_write_mb"] = round(sum(s["shuffleWriteBytes"] for s in stages) / 1e6, 3)
        big = max(stages, key=lambda s: s["shuffleReadBytes"], default=None)   # stage qui lit le plus de shuffle
        if big and big["shuffleReadBytes"] > 0:
            tasks = _get(base, f"/stages/{big['stageId']}/{big['attemptId']}/taskList?length=100000")
            ok = [t for t in tasks if t.get("status") == "SUCCESS" and t.get("taskMetrics")]
            dur = [t["duration"] for t in ok]
            rec = [t["taskMetrics"]["shuffleReadMetrics"]["recordsRead"] for t in ok]
            if ok:
                m.update(task_max_ms=max(dur), task_median_ms=statistics.median(dur),
                         task_ratio=round(max(dur) / max(statistics.median(dur), 1), 2),
                         rec_max=max(rec), rec_median=statistics.median(rec),
                         rec_ratio=round(max(rec) / max(statistics.median(rec), 1), 2))
    except Exception as e:
        print(f"[mesure] métriques Spark UI indisponibles : {e}")
    return m


def bench(spark, label, make, repeats=3, extra=None):
    """1 exécution de chauffe (non comptée) puis `repeats` mesures ; renvoie la médiane de chaque indicateur."""
    measure(spark, make())
    runs = [measure(spark, make()) for _ in range(repeats)]
    med = {k: round(statistics.median(r[k] for r in runs), 3) for k in runs[0]}
    return {"test": label, **(extra or {}), **med, "durees_s": "|".join(str(r["duration_s"]) for r in runs)}


# ------------------------------------------------------------------ outils
@contextlib.contextmanager
def conf(spark, settings):
    """Applique des confs Spark SQL le temps d'un bloc, puis les restaure."""
    old = {k: spark.conf.get(k, None) for k in settings}
    for k, v in settings.items():
        spark.conf.set(k, v)
    try:
        yield
    finally:
        for k, v in old.items():
            spark.conf.unset(k) if v is None else spark.conf.set(k, v)


def plan_text(df, mode="formatted"):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode)
    return buf.getvalue()


def plan_summary(text):
    return {k: text.count(k) for k in ["Exchange", "SortMergeJoin", "BroadcastHashJoin", "ShuffledHashJoin",
                                       "HashAggregate", "Sort ["]}


def save_csv(name, rows):
    path = f"{OUT}/{name}.csv"
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader(); w.writerows(rows)
    print(f"\n[résultats] {path}")


def env_info(spark):
    try:
        ram = round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1e9, 1)
    except Exception:
        ram = None
    info = {"os": platform.platform(), "cpu_logiques": os.cpu_count(), "ram_go": ram,
            "python": platform.python_version(), "spark": spark.version,
            "master": spark.sparkContext.master, "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions")}
    json.dump(info, open(f"{OUT}/environnement.json", "w"), indent=2)
    print("[environnement]", json.dumps(info))
    return info
```

## `10_batch_indicateurs.py`

Pipeline batch et indicateurs.

```python
"""MISSION 4 : pipeline batch Spark -> tables analytiques (CA des commandes payées, nb de commandes, popularité)."""
from pyspark.sql import functions as F
from config import get_spark, p
from m4_common import indicators, rd

spark = get_spark("m4-indicateurs")
res = indicators(spark)

# ---- Écriture des tables analytiques (Delta) : une action par table
for name, df in res.items():
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(p("gold", f"batch_{name}"))
    print(f"[batch] gold/batch_{name}: {spark.read.format('delta').load(p('gold', f'batch_{name}')).count()} lignes")

print("\n-- CA des commandes payées (10 derniers jours)")
res["ca_jour"].orderBy(F.desc("order_date")).show(10)
print("-- Top 10 produits par score de popularité")
res["popularite"].orderBy("rang").show(10)

# ---- Même indicateur en Spark SQL (nombre de commandes par statut) + vérification d'égalité
rd(spark, "silver", "commandes").createOrReplaceTempView("commandes")
sql = spark.sql("SELECT statut, COUNT(*) AS nb_commandes FROM commandes GROUP BY statut ORDER BY nb_commandes DESC")
sql.show()
n_sql = sql.agg(F.sum("nb_commandes")).first()[0]
n_df = res["commandes_statut"].agg(F.sum("nb_commandes")).first()[0]
print(f"Contrôle SQL vs DataFrame : {n_sql} = {n_df} -> {'OK' if n_sql == n_df else 'ERREUR'}")

# ---- Contrôle 1 : un paiement réémis ne doit pas être compté deux fois
bp = (rd(spark, "bronze", "paiements")
      .select("payment_id", F.col("montant").cast("double").alias("montant"), F.lower(F.trim("statut")).alias("statut"))
      .filter("statut = 'valide' and montant is not null"))
naif = bp.agg(F.round(F.sum("montant"), 2)).first()[0]
dedup = bp.dropDuplicates(["payment_id"]).agg(F.round(F.sum("montant"), 2)).first()[0]
print(f"\nContrôle doublons (Bronze, paiements valides) : somme naïve = {naif} | dédupliquée = {dedup} "
      f"| surcomptage évité = {round(naif - dedup, 2)}")

# ---- Contrôle 2 : cohérence avec le Gold de la mission 3
ca_batch = res["ca_jour"].agg(F.round(F.sum("ca_paye"), 2)).first()[0]
ca_gold = rd(spark, "gold", "agg_ventes_jour").agg(F.round(F.sum("ca_paye"), 2)).first()[0]
print(f"Contrôle cohérence : CA batch = {ca_batch} | CA gold (mission 3) = {ca_gold} -> {'OK' if ca_batch == ca_gold else 'ECART'}")
```

## `11_plans_explain.py`

Plans d'exécution.

```python
"""MISSION 4 : analyse des plans d'exécution (explain), shuffles et jointures. Option --pause pour la Spark UI."""
import argparse
from config import get_spark
from m4_common import CONF_REF, OUT, conf, indicators, plan_summary, plan_text, rd

ap = argparse.ArgumentParser()
ap.add_argument("--pause", action="store_true", help="garde la Spark UI ouverte (http://localhost:4040)")
a = ap.parse_args()
spark = get_spark("m4-plans")


def requete(broadcast):
    f, dp, dc = rd(spark, "gold", "fact_interactions"), rd(spark, "gold", "dim_produit"), rd(spark, "gold", "dim_client")
    if broadcast:
        from pyspark.sql.functions import broadcast as b
        dp, dc = b(dp), b(dc)
    return (f.join(dp, "product_id").join(dc, "user_id")                    # transformations (paresseuses)
             .groupBy("categorie", "segment").count())


cas = {
    "reference_sortmerge": (CONF_REF, requete(False)),
    "optimise_broadcast": ({**CONF_REF, "spark.sql.autoBroadcastJoinThreshold": "10m"}, requete(True)),
    "indicateur_popularite": (CONF_REF, indicators(spark)["popularite"]),
}
for nom, (c, df) in cas.items():
    with conf(spark, c):
        txt = plan_text(df)                                                  # explain("formatted")
    open(f"{OUT}/plans/{nom}.txt", "w").write(txt)
    print(f"\n{'=' * 10} {nom} {'=' * 10}\n{txt}\nRésumé : {plan_summary(txt)}")

print("""
GRILLE DE LECTURE (à recopier dans le rapport)
- Transformations (paresseuses) : join, groupBy, agg, filter, withColumn -> construisent le plan, rien ne s'exécute.
- Actions : write / count / show / collect -> déclenchent un job Spark.
- Narrow : Filter, Project, Scan, HashAggregate partiel (pas de déplacement de données).
- Wide  : 'Exchange' = shuffle (hashpartitioning, rangepartitioning, SinglePartition pour rank()) -> nouveau stage.
- Jointures : SortMergeJoin = 2 Exchange + 2 Sort ; BroadcastHashJoin = BroadcastExchange de la petite table, pas de shuffle du gros côté.
Spark UI : onglet SQL / DataFrame (graphe du plan), onglet Stages (shuffle read/write, durée des tâches), onglet Jobs.""")
if a.pause:
    input("\nSpark UI sur http://localhost:4040 — faites vos captures puis appuyez sur Entrée...")
```

## `12_bench_jointures.py`

Optimisation de jointure.

```python
"""MISSION 4 : benchmark de jointures (référence sort-merge vs shuffled hash vs broadcast) + équivalence des résultats."""
import argparse
from pyspark.sql import functions as F
from config import get_spark
from m4_common import CONF_REF, OUT, bench, conf, env_info, plan_text, rd, save_csv

ap = argparse.ArgumentParser()
ap.add_argument("--repeat", type=int, default=3)
a = ap.parse_args()
spark = get_spark("m4-jointures")
env_info(spark)


def requete(broadcast):
    f, dp, dc = rd(spark, "gold", "fact_interactions"), rd(spark, "gold", "dim_produit"), rd(spark, "gold", "dim_client")
    if broadcast:
        dp, dc = F.broadcast(dp), F.broadcast(dc)
    return (f.join(dp, "product_id").join(dc, "user_id").groupBy("categorie", "segment")
             .agg(F.count("*").alias("nb_events"), F.round(F.sum("prix"), 2).alias("somme_prix")))


VARIANTES = {
    "reference_sortmerge": (CONF_REF, False),
    "shuffled_hash": ({**CONF_REF, "spark.sql.join.preferSortMergeJoin": "false"}, False),
    "optimise_broadcast": ({**CONF_REF, "spark.sql.autoBroadcastJoinThreshold": "10m"}, True),
}
rows, resultats = [], {}
n = rd(spark, "gold", "fact_interactions").count()
for nom, (c, bc) in VARIANTES.items():
    with conf(spark, c):
        open(f"{OUT}/plans/jointure_{nom}.txt", "w").write(plan_text(requete(bc)))
        rows.append(bench(spark, nom, lambda: requete(bc), a.repeat, {"lignes_fait": n}))
        resultats[nom] = sorted(tuple(r) for r in requete(bc).collect())
    print(rows[-1])

ref = resultats["reference_sortmerge"]
for nom, r in resultats.items():
    print(f"Équivalence {nom} vs référence : {'OK' if r == ref else 'DIFFÉRENT'} ({len(r)} groupes)")
base = next(r for r in rows if r["test"] == "reference_sortmerge")["duration_s"]
for r in rows:
    r["gain_vs_reference"] = round(base / r["duration_s"], 2) if r["duration_s"] else None
save_csv("bench_jointures", rows)
```

## `13_bench_skew.py`

Data skew.

```python
"""MISSION 4 : data skew (40 % des interactions sur P00042) -> mesure puis corrections (AQE, salage, broadcast)."""
import argparse
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from config import get_spark, p
from m4_common import CONF_REF, bench, conf, env_info, rd, save_csv

HOT, FRAC, N_SALT = "P00042", 0.4, 8
ap = argparse.ArgumentParser()
ap.add_argument("--repeat", type=int, default=3)
a = ap.parse_args()
spark = get_spark("m4-skew")
env_info(spark)

# ---- Jeu déséquilibré, figé sur disque pour que toutes les mesures portent sur les mêmes données (graine 42)
ev = rd(spark, "gold", "fact_interactions").select("event_id", "product_id", "user_id", "event_type")
chemin = p("gold", "_bench_fact_interactions_skew")
if not DeltaTable.isDeltaTable(spark, chemin):
    (ev.withColumn("product_id", F.when(F.rand(42) < FRAC, F.lit(HOT)).otherwise(F.col("product_id")))
       .write.format("delta").mode("overwrite").save(chemin))
ev_skew = spark.read.format("delta").load(chemin)
dim = rd(spark, "gold", "dim_produit").select("product_id", "categorie")
for nom, d in [("équilibré", ev), ("déséquilibré", ev_skew)]:
    top = d.groupBy("product_id").count().orderBy(F.desc("count")).first()
    print(f"Part du produit le plus fréquent ({nom}) : {top['product_id']} = {top['count'] / d.count():.1%}")


def jointure(e, broadcast=False):
    return (e.join(F.broadcast(dim) if broadcast else dim, "product_id")
             .groupBy("product_id", "categorie").agg(F.count("*").alias("nb")))


def salage(e):
    """Salage de la clé chaude : le gros côté est réparti sur N_SALT sous-clés, la dimension est répliquée N_SALT fois."""
    big = e.withColumn("salt", F.when(F.col("product_id") == HOT, (F.rand(7) * N_SALT).cast("int")).otherwise(F.lit(0)))
    d = dim.withColumn("salt", F.explode(F.when(F.col("product_id") == HOT, F.sequence(F.lit(0), F.lit(N_SALT - 1)))
                                          .otherwise(F.array(F.lit(0)))))
    return big.join(d, ["product_id", "salt"]).groupBy("product_id", "categorie").agg(F.count("*").alias("nb"))


AQE = {"spark.sql.adaptive.enabled": "true", "spark.sql.adaptive.skewJoin.enabled": "true",
       "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
       "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "64k",     # abaissé car volumes réduits
       "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64k",
       "spark.sql.adaptive.coalescePartitions.enabled": "false",
       "spark.sql.autoBroadcastJoinThreshold": "-1"}

STRATS = [
    ("1_equilibre_reference", CONF_REF, lambda: jointure(ev)),
    ("2_skew_reference", CONF_REF, lambda: jointure(ev_skew)),
    ("3_skew_aqe_skewjoin", AQE, lambda: jointure(ev_skew)),
    ("4_skew_salage", CONF_REF, lambda: salage(ev_skew)),
    ("5_skew_broadcast", CONF_REF, lambda: jointure(ev_skew, broadcast=True)),
]
rows, res = [], {}
for nom, c, make in STRATS:
    with conf(spark, c):
        rows.append(bench(spark, nom, make, a.repeat))
        res[nom] = sorted(tuple(r) for r in make().collect())
    print(rows[-1])
ref = res["2_skew_reference"]
for nom in ["3_skew_aqe_skewjoin", "4_skew_salage", "5_skew_broadcast"]:
    print(f"Équivalence {nom} vs 2_skew_reference : {'OK' if res[nom] == ref else 'DIFFÉRENT'}")
save_csv("bench_skew", rows)
print("Lire : rec_ratio / task_ratio = max / médiane des tâches du stage de jointure (1 = parfaitement équilibré).")
```

## `14_bench_scalabilite.py`

Scalabilité batch.

```python
"""MISSION 4 : scalabilité batch -- le pipeline d'indicateurs sur plusieurs volumes de données."""
import argparse
from pyspark.sql import functions as F
from config import get_spark
from m4_common import bench, env_info, rd, save_csv

ap = argparse.ArgumentParser()
ap.add_argument("--dates", nargs="+", default=["2026-10-16", "2026-11-01", "2026-12-01"],
                help="bornes (exclues) : plus la date est tardive, plus le volume traité est grand")
ap.add_argument("--repeat", type=int, default=3)
ap.add_argument("--label", default="", help="étiquette libre (ex. echelle0.05)")
a = ap.parse_args()
spark = get_spark("m4-scalabilite")
env_info(spark)
from m4_common import indicators

rows = []
for d in a.dates:
    n = (rd(spark, "silver", "interactions").filter(F.col("event_date") < d).count()
         + rd(spark, "silver", "commandes").filter(F.col("order_date") < d).count()
         + rd(spark, "silver", "paiements").filter(F.col("payment_date") < d).count())
    r = bench(spark, f"indicateurs_<{d}", lambda: list(indicators(spark, d).values()), a.repeat,
              {"date_to": d, "lignes_entree": n, "etiquette": a.label})
    r["debit_lignes_s"] = round(n / r["duration_s"]) if r["duration_s"] else None
    rows.append(r); print(r)
save_csv(f"bench_scalabilite{('_' + a.label) if a.label else ''}", rows)
```
