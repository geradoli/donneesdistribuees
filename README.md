# Kit du projet final : générateur de données

`generer_donnees_projet.py` produit les données du sujet « Real-Time E-Commerce Data Platform ».
Prérequis : Python 3.10 ou plus, `numpy`, `pandas` (et `pyarrow` pour `--format parquet`).
Ils sont déjà présents dans le conteneur Jupyter des TP. Le mode Kafka demande en plus `pip install kafka-python-ng`.

## 1. Historique (batch)

```bash
python generer_donnees_projet.py --echelle 0.1                         # 10 % des volumes, environ 3 s
python generer_donnees_projet.py --echelle 1                           # volumes cibles, environ 30 s, 480 Mio
python generer_donnees_projet.py --echelle 1 --skew 0.4 --sortie donnees_skew   # scénario data skew
```

| Fichier | Lignes à l'échelle 1 | Champs |
|---|---|---|
| `clients.csv` | 100 000 | user_id, date_inscription, ville, segment |
| `produits.csv` | 10 000 | product_id, categorie, prix |
| `interactions/part-*.csv` | 5 000 000 + doublons | event_id, user_id, product_id, session_id, event_type, event_ts, ingestion_ts, order_id |
| `commandes.csv` | 500 000 + doublons | order_id, user_id, montant, statut, date_commande, nb_articles |
| `lignes_commande.csv` | environ 875 000 | order_id, product_id, quantite, prix_unitaire |
| `paiements.csv` | 500 000 + doublons | payment_id, order_id, montant, statut, moyen, date_paiement |
| `_resume.json` | | paramètres, volumes et nombre d'anomalies injectées |

Ce qui est garanti :
- même graine, mêmes données (`--graine`, 42 par défaut) ;
- chaque commande a exactement un paiement, du même montant, daté 5 s à 10 min après la commande ;
- le montant d'une commande est égal à la somme de ses lignes ;
- chaque commande a un événement `purchase` dans les interactions (même `order_id`) ;
- les événements d'une session sont dans l'ordre chronologique ; période : 1er octobre au 30 novembre 2026.

Les six scénarios du sujet :

| Scénario | Option | Défaut |
|---|---|---|
| Normal | aucune | |
| Data skew | `--skew 0.4` : 40 % des interactions sur `P00042` | 0 |
| Événements tardifs | `--tardifs` : part reçue 2 à 30 min après `event_ts` (voir `ingestion_ts`) | 0,02 |
| Doublons | `--doublons` : lignes réémises avec le même identifiant | 0,01 |
| Données invalides | `--invalides` : clés nulles, produit ou commande inconnus, montant négatif, date impossible, type inconnu | 0,005 |
| Pic de charge | mode flux, `--scenario pic` | |

Les anomalies ne sont signalées dans aucune colonne : c'est à votre couche Silver de les trouver.
`_resume.json` vous donne les nombres attendus pour vérifier vos règles.

## 2. Flux (streaming)

```bash
# vers Kafka (topics clicks, orders, payments ; clés : user_id pour clicks, order_id pour les deux autres)
python generer_donnees_projet.py --flux --cible kafka --serveur localhost:9092 --debit 100 --duree 300
# vers des fichiers JSONL (un fichier par seconde et par topic, écriture atomique), si Kafka n'est pas prêt
python generer_donnees_projet.py --flux --cible fichiers --sortie-flux flux --debit 100
```

`--scenario` : `normal`, `pic` (le débit monte de 1x à 10x sur la durée), `skew`, `tardifs` (5 % d'événements datés
2 à 15 min dans le passé), `doublons`, `invalides`, `mix` (tout à la fois).
Chaque message porte `ts_envoi` : utilisez-le pour mesurer la latence de bout en bout.
Si le producteur affiche « retard », c'est lui le goulot : notez-le dans vos mesures.
Utilisez la même `--echelle` qu'en batch pour que les clients et produits du flux existent dans vos référentiels.

## Conseils

- Commencez à l'échelle 0.1, passez à 1 pour les benchmarks. Indiquez toujours l'échelle utilisée.
- Ne versionnez pas les données générées : ajoutez `donnees_brutes/` et `flux/` à `.gitignore`.
