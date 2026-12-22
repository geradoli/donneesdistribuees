# Mission 3 — Lakehouse Bronze / Silver / Gold (Delta Lake)

Source : `generer_donnees_projet.py` (kit, copié ici). Tables : clients, produits, lignes_commande, commandes, paiements, interactions.

## Lancement
```bash
pip install -r requirements.txt        # pyspark 3.5.1 + delta-spark 3.2.0 (Java 11/17 requis)
ECHELLE=0.05 ./run_pipeline.sh         # génération + 2 lots + démo (log : demo_versioning.log)
```
Pas à pas : `python generer_donnees_projet.py --echelle 0.05 --graine 42 --sortie donnees_brutes`, puis
`01_bronze.py --batch-id 1 --date-to 2026-11-01` → `02_silver.py --batch-id 1` → `03_gold.py`,
puis `01_bronze.py --batch-id 2 --date-from 2026-11-01 --no-reference` → `02_silver.py --batch-id 2` → `03_gold.py`,
enfin `04_demo_versioning.py`. Variables : `LAKE_PATH` (`./lake`), `RAW_PATH` (`./donnees_brutes`), `SPARK_MASTER`.
Le kit accepte `--format parquet` et découpe `interactions` en dossier `part-*` au-delà de ~1 M de lignes : Bronze gère ces cas.
Pour les scénarios du sujet (skew, etc.), ajoutez par exemple `--skew 0.4` à la commande de génération.

**Pourquoi deux lots ?** Le kit produit un seul jeu (1er oct. → 30 nov. 2026). Bronze le charge en deux lots incrémentaux par date métier (octobre, puis novembre) afin d'obtenir plusieurs versions Delta à comparer ; les référentiels (clients, produits, lignes) ne sont chargés qu'au lot 1.

## Architecture
```
CSV/Parquet du kit ─► BRONZE (brut, string, append) ─► SILVER (typé, dédupliqué, enrichi) ─► GOLD (étoile + agrégats)
                      _batch_id _ingest_ts             MERGE idempotent sur clé métier        overwrite => nouvelle version
                      _ingest_date _source_file        _rejected, _quality_report
```

| Couche | Tables | Partition | Justification |
|---|---|---|---|
| Bronze | 6 tables brutes | `_ingest_date` (interactions) | rejeu/purge par lot ; petites tables non partitionnées |
| Silver | clients, produits, lignes_commande, commandes, paiements | aucune | volumes modestes, MERGE sur clé |
| Silver | interactions | `event_month` | requêtes temporelles ; le jour donnerait trop de petits fichiers |
| Silver | `_rejected` (partition `source_table`), `_quality_report` | | traçabilité |
| Gold | dim_client, dim_produit, dim_date | aucune | petites dimensions |
| Gold | fact_commandes, fact_lignes_commande, fact_interactions | `order_month` / `event_month` | idem |
| Gold | agg_ventes_jour, agg_popularite_produit, agg_ca_categorie, agg_activite_client_jour | aucune | agrégats compacts ; `agg_activite_client_jour` réutilisable pour Feast |

## Règles Silver (alignées sur les anomalies du kit)
- Typage, trim, vide → NULL, casse normalisée. Horodatage invalide (`2026-13-45 99:00:00`) → NULL grâce à `timeParserPolicy=CORRECTED`.
- Rejets (`silver/_rejected`, ligne brute JSON + motif) : `user_id` nul, `P99999` (produit inconnu), `VIEW?` (type invalide), horodatage invalide, montant `-1`/nul, paiement vers `O9999999` (orphelin).
- Doublons (même identifiant réémis) : `row_number()` puis `MERGE` → idempotent, y compris entre lots.
- Enrichissement : interactions (catégorie, prix produit, ville, segment, date d'inscription, **`ingestion_delay_s` et `is_late`** = retard ≥ 120 s, utile pour la mission 5) ; commandes (segment) ; paiements (`user_id`).
- `lignes_commande` n'a pas de clé unique : rechargée en entier et écrite en `overwrite` (idempotent).
- `_quality_report` : par lot et table, `bronze_rows`, `duplicates`, `rejected`, `valid_rows`.

## Règles Gold
- `fact_commandes` : `paid_amount` = somme des paiements `valide` ; `is_paid` = statut `payee` **et** paiement valide. CA payé = somme de `paid_amount` des commandes `is_paid` (un paiement réémis n'est compté qu'une fois).
- `fact_lignes_commande` (grain ligne, `montant_ligne = quantite × prix_unitaire`), `fact_interactions` (grain événement), `dim_date` (`date_key` = yyyyMMdd).
- Popularité produit : score pondéré vue=1, panier=3, achat=5, retrait=0. `OPTIMIZE` après chaque écriture.

## Versioning (`04_demo_versioning.py`)
Historique (`history()`), `versionAsOf` / `timestampAsOf` (silver.commandes v0 vs courante ; CA gold octobre vs octobre+novembre), puis incident simulé (suppression des paiements `valide`) corrigé par `restoreToVersion`, avec assertion. La démo compare aussi anomalies injectées (`_resume.json`) et rejets/doublons détectés.

## Requêtes BI
```sql
SELECT d.date, a.ca_paye FROM delta.`lake/gold/agg_ventes_jour` a JOIN delta.`lake/gold/dim_date` d USING (date_key) ORDER BY d.date;
SELECT * FROM delta.`lake/gold/agg_popularite_produit` ORDER BY score_popularite DESC LIMIT 10;
SELECT reject_reason, count(*) FROM delta.`lake/silver/_rejected` WHERE source_table='interactions' GROUP BY 1;
```

## Limites connues
- Code non exécuté dans l'environnement de rédaction (pas d'accès aux jars Delta) : à lancer et valider chez vous.
- Pas de Kafka/CDC ici (mission 5). Dimensions en SCD type 1. Le MERGE des interactions scanne toute la table.
- Un rejet de commande (ex. `montant = -1`) entraîne le rejet en cascade de son paiement (`orphan_order`) ; relancer un lot ré-ajoute ses rejets dans `_rejected` (tracés par `_batch_id`).
