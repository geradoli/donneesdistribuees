# Mission 5 — Traitement en continu avec Kafka et Spark Structured Streaming

Moteur retenu : **Spark Structured Streaming** (un seul moteur est demandé). Broker : **Kafka** (1 nœud, mode KRaft, via Docker Compose).
Les résultats sont écrits en **Delta** dans `lake/stream/` (même lakehouse que les missions 3 et 4).

```
21_producteur.py ──► Kafka : clicks | orders | payments ──► 22_stream_spark.py (5 requêtes) ──► Delta lake/stream/
 (JSON, scénarios)    clé : product_id | order_id | order_id    validation · dédup · watermark       *_clean, dead_letter_*,
                                                                 fenêtres 1 min / 5 min               clics_par_produit_1min,
                                                                 checkpoints                          paiements_5min, _batch_metrics
24_analyse.py ◄── manifeste du producteur + progression Spark (progress_*.jsonl) + tables Delta
```

## 1. Prérequis
- Missions 3/4 : même venv, Java 17, PySpark 3.5.1 + delta-spark 3.2.0. Ajoutez `confluent-kafka` : `pip install -r requirements.txt` (déjà ajouté au fichier).
- **Docker** (sous WSL2 : Docker Desktop avec l'intégration WSL activée). Sans Docker : télécharger Kafka 3.7 (archive binaire) et le lancer en mode KRaft sur `localhost:9092`.
- Internet au premier lancement : Spark télécharge le connecteur `spark-sql-kafka-0-10_2.12:3.5.1` (configuré dans `m5_common.py`).
- Prévoir ≥ 8 Go de RAM libres : 5 requêtes streaming + Kafka sur une seule machine.
- Variables utiles : `KAFKA_BOOTSTRAP` (`localhost:9092`), `CHECKPOINT_ROOT` (`./checkpoints`), `RESULTS_PATH` (`./resultats`).

## 2. Fichiers
| Fichier | Rôle |
|---|---|
| `docker-compose.yml` | Kafka mono-nœud (profil `streaming`) |
| `m5_common.py` | session Spark + Kafka, schémas, règles de validation, écritures Delta idempotentes |
| `20_kafka_topics.py` | `create` / `describe` / `delete` / `reset` des topics |
| `21_producteur.py` | producteur JSON, scénarios (débit, tardifs, doublons, invalides, skew), manifeste de vérité terrain |
| `22_stream_spark.py` | job Spark Structured Streaming |
| `23_consommateur_test.py` | consommateur de contrôle (messages, répartition par partition) |
| `24_analyse.py` | pertes, doublons, latence, débit, agrégats, tardifs, reprise → JSON + `resultats/m5_synthese.csv` |
| `26_reset.sh`, `27_run_scenario.sh`, `28_test_resilience.sh` | remise à zéro, scénario complet, test de panne |

## 3. Exécution étape par étape (depuis `lakehouse/`, venv activé)

**Étape 1 — Kafka et topics**
```bash
docker compose --profile streaming up -d
python 20_kafka_topics.py create
python 20_kafka_topics.py describe          # partitions, leader, réplicas, ISR (capture pour le rapport)
```
**Étape 2 — Publier puis consommer (test manuel)**
```bash
python 21_producteur.py --tag essai --rate 50 --duration 10
python 23_consommateur_test.py clicks       # messages + répartition par partition
python 23_consommateur_test.py payments
```
Vérifiez que chaque `payment` est sur la même partition que sa commande (clé `order_id` commune).

**Étape 3 — Un scénario complet** (le script remet l'état à zéro, démarre le job, attend qu'il soit prêt, produit, laisse rattraper, analyse)
```bash
./27_run_scenario.sh normal --rate 100
```
Le premier lancement est long (téléchargement des jars). Suivi : `tail -f resultats/job_<tag>.log` ; Spark UI : http://localhost:4040/StreamingQuery/.

**Étape 4 — Les scénarios du sujet** (`DUR=` pour la durée de production en secondes)
```bash
./27_run_scenario.sh normal      --rate 100                                          # chaîne de bout en bout
DUR=120 ./27_run_scenario.sh pic --rate 100 --ramp-to 1000                           # montée en charge
./27_run_scenario.sh skew        --rate 200 --skew-frac 0.4                          # 40 % des clics sur un produit
./27_run_scenario.sh tardifs     --rate 200 --late-frac 0.1 --late-min 30 --late-max 600
./27_run_scenario.sh doublons    --rate 200 --dup-frac 0.05
./27_run_scenario.sh invalides   --rate 200 --invalid-frac 0.05
./27_run_scenario.sh debit_bas   --rate 100        # deux débits streaming au minimum
./27_run_scenario.sh debit_haut  --rate 500        # augmentez tant que la machine suit, sinon expliquez le goulot
```
**Étape 5 — Reprise après panne** (SIGKILL du job pendant la production, redémarrage sur les mêmes checkpoints)
```bash
./28_test_resilience.sh                    # DUR=90 CRASH=40 RATE=200 modifiables
```
Les analyses s'accumulent dans `resultats/m5_synthese.csv` (une ligne par run) et `resultats/m5_<label>.json` (détail).
**Un run = un état remis à zéro** (`26_reset.sh` est appelé par les scripts) : les agrégats ne contiennent pas l'étiquette du run et ne peuvent pas être filtrés.

## 4. Comment répondre aux questions du sujet

**Topics et clés de partitionnement.** `clicks` → `product_id` (ordre et regroupement par produit ; risque de hot spot, observable avec le scénario skew et `23_consommateur_test.py`). `orders` → `order_id` (répartition uniforme). `payments` → `order_id` (même partition que la commande : co-partitionnement). 3 partitions par topic, réplication 1 (broker unique : pas de tolérance à la panne du broker — à écrire tel quel dans le rapport). Preuve : `20 describe` + répartition affichée par `23`.

**Sérialisation.** JSON UTF-8, horodatages ISO-8601 UTC. `publish_ts_ms` (instant de publication) sert à mesurer la latence. Limite : JSON n'impose pas de schéma ; Avro + registre de schémas serait l'amélioration naturelle.

**Pipeline et agrégations.** Deux agrégations en temps événement : `clics_par_produit_1min` (fenêtre 1 min par produit : interactions, vues, paniers, achats) et `paiements_5min` (somme et nombre des paiements `valide`, fenêtre 5 min). Écrites en mode `update`, puis `MERGE` (upsert) dans Delta.

**Temps événement, watermark, déduplication, checkpoints.**
- Temps événement : champs `event_ts` / `date_paiement`, pas l'heure d'arrivée.
- Watermark : retard admissible de 120 s (`--watermark-s`). Une fenêtre se ferme quand le watermark (plus grand temps événement vu − 120 s) la dépasse.
- Déduplication : `dropDuplicates([id, event_time])` après `withWatermark` (l'état est purgé par le watermark) pour les agrégats ; `dropDuplicates` sur le micro-batch + `MERGE` insert-only pour les tables `*_clean` (sans état, valable aussi pour les arrivées très tardives).
- Checkpoints : `checkpoints/<requête>/` (offsets Kafka, état, métadonnées). Ne changez pas `STREAM_SHUFFLE_PARTITIONS` ni la logique d'une requête sans `26_reset.sh`.

**Devenir des événements trop tardifs** (retard > 120 s), trois effets distincts :
1. dans les **fenêtres** : écartés par Spark (comptés dans `lignes_ecartees_par_watermark`, lu dans `progress_*.jsonl`) ; les résultats déjà émis ne sont pas modifiés ;
2. dans `*_clean` : **conservés** et marqués `is_too_late = true` (retard Kafka − temps événement > watermark) ;
3. ils restent donc récupérables pour une correction batch (relecture Delta + recalcul de la fenêtre concernée).
Le test `tardifs` compare agrégat observé et attendu (hors tardifs). L'écart se concentre autour du seuil : Spark applique le watermark global au micro-batch, alors que `is_too_late` utilise le retard de chaque événement ; expliquez-le dans l'analyse.

**Rejets.** Les messages invalides (JSON cassé, champ obligatoire manquant, type ou montant invalide, date illisible) vont dans `lake/stream/dead_letter_<topic>` avec le message brut et le motif ; ils ne bloquent pas le flux.

**Reprise après interruption.** `28_test_resilience.sh` tue le job (SIGKILL) en pleine production, laisse produire 5 s, relance sur les mêmes checkpoints. `24_analyse.py --recovery-tag` donne : délai du redémarrage au premier batch, retard Kafka (lag) à ce moment, délai jusqu'à lag = 0. `micro_batchs_rejoues` prouve que le batch en cours au moment de la panne a été rejoué. Distinguez dans le rapport **reprise de traitement** (obtenue ici) et **haute disponibilité** (non obtenue : un seul broker, un seul driver, interruption de service pendant la panne).

**Garanties de livraison de bout en bout — ce qui est configuré, ce qui est mesuré.**
| Maillon | Mécanisme | Garantie visée |
|---|---|---|
| Producteur → Kafka | `enable.idempotence=true`, `acks=all` | pas de doublon dû aux retries du producteur |
| Kafka → Spark | offsets et journal dans le checkpoint | *at-least-once* : un batch interrompu est rejoué |
| Spark → Delta (`*_clean`) | `MERGE` insert-only sur l'identifiant | rejeu sans doublon |
| Spark → Delta (agrégats) | `MERGE` upsert sur (fenêtre, clé) | rejeu = mêmes valeurs réécrites |
Effet recherché : **exactly-once effectif** dans les tables. Ne l'affirmez que s'il est mesuré : `pertes = 0` et `doublons_restants = 0` dans `24_analyse.py` (y compris après panne et avec `--dup-frac`). Limites à citer : broker unique (RF = 1), `failOnDataLoss=false` (si Kafka purge des données avant lecture, la perte est silencieuse), rétention Kafka de 24 h.

**Mesures.**
- Débit : *publié* (`debit_reel_msgs_s`, manifeste) et *traité* (`processedRowsPerSecond`, médiane/max par requête). Consignez le débit réellement atteint, pas la cible.
- Latence de bout en bout (définition explicite) : `sink_ts_ms − publish_ts_ms`, c'est-à-dire de la publication Kafka au début de l'écriture Delta du micro-batch qui contient l'événement (inclut l'attente du trigger, la lecture, la validation, la déduplication). Rapportée en p50/p95/p99 par topic. Elle dépend de `--trigger` (défaut 5 s) : testez 2 s et 5 s.
- Retard accumulé : `lag_max_messages` (offset le plus récent − offset lu). Un lag qui croît sans redescendre = le moteur ne suit plus.
- Si un débit dépasse la machine : repérez le goulot (`duree_batch_max_ms`, `addBatch_ms`, CPU) et expliquez-le au lieu de déclarer l'essai réussi. Pistes à tester : coût du `MERGE` Delta par micro-batch, nombre de partitions de shuffle, producteur Python, mémoire du driver.

## 5. Gabarit des tableaux du rapport (à remplir avec vos mesures)
| Scénario | Débit publié (clics/s) | Débit traité médian (lignes/s) | Latence p50 / p95 / p99 (s) | Lag max | Pertes | Doublons restants |
|---|---|---|---|---|---|---|
| normal / pic / skew / … | | | | | | |

| Test de panne | Délai redémarrage → 1er batch (s) | Lag au 1er batch | Délai → lag 0 (s) | Pertes | Doublons restants | Micro-batchs rejoués |
|---|---|---|---|---|---|---|

Captures utiles : `20 describe`, onglet *Structured Streaming* de la Spark UI (durée des batchs, débit, état), répartition par partition de `23`, extraits de `clics_par_produit_1min` et `paiements_5min` :
```bash
python -c "from config import get_spark,p; s=get_spark('q'); s.read.format('delta').load(p('stream','clics_par_produit_1min')).orderBy('window_start','product_id').show(20,False)"
```

## 6. Dépannage
| Symptôme | Piste |
|---|---|
| `NoBrokersAvailable` / `Connection refused` | Kafka non démarré : `docker compose --profile streaming ps` ; adresse `KAFKA_BOOTSTRAP` |
| Le job reste bloqué au lancement | téléchargement des jars Maven (internet, proxy) ; voir `resultats/job_<tag>.log` |
| `Failed to find data source: kafka` | connecteur non résolu : relancer avec internet, vérifier la version Spark (3.5.1) |
| Erreur de checkpoint / schéma d'état incompatible | requête ou partitions de shuffle modifiées : `./26_reset.sh` |
| `ConcurrentAppendException` sur Delta | ne pas lancer deux jobs sur les mêmes tables ; un run à la fois |
| Latences très élevées dès le début | job démarré après le producteur (backlog) ; utilisez `27_run_scenario.sh` qui attend `ready_<tag>` |
| `Topic marked for deletion` | attendre quelques secondes puis relancer `20_kafka_topics.py create` |

## 7. Limites à annoncer
- Un broker, un nœud Spark en `local[*]` : pas de tolérance réelle aux pannes de broker ni de nœud ; les mesures de débit sont celles d'une machine unique partagée entre Kafka, Spark et le producteur.
- Le code n'a pas pu être exécuté dans l'environnement de rédaction (ni Kafka ni jars Maven) : seul le générateur du producteur a été testé en `--dry-run`. Vérifiez les sorties avant de les interpréter.
- Le producteur simule les événements à partir des identifiants du kit (`clients.csv`, `produits.csv`) avec le temps réel ; il ne rejoue pas les lignes du kit.
