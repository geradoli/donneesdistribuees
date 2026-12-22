#!/usr/bin/env python3
"""
Générateur commun du projet final « Real-Time E-Commerce Data Platform ».
Module Données distribuées, M2, Sup de Vinci Nantes (Massamba GUEYE).

Deux modes :

  1) Historique (batch) : écrit des fichiers CSV cohérents.
       python generer_donnees_projet.py --echelle 0.1
       python generer_donnees_projet.py --echelle 1 --skew 0.4 --sortie donnees_skew

  2) Flux (streaming) : publie des événements dans Kafka ou dans des fichiers JSONL.
       python generer_donnees_projet.py --flux --cible kafka --serveur localhost:9092 --debit 100 --duree 300
       python generer_donnees_projet.py --flux --cible fichiers --scenario tardifs --debit 50

Les identifiants clients et produits sont les mêmes dans les deux modes (même graine).
À l'échelle 1 : 100 000 clients, 10 000 produits, 5 000 000 d'interactions,
500 000 commandes, 500 000 paiements (plus les doublons et lignes invalides demandés).
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

DEBUT = pd.Timestamp("2026-10-01 00:00:00")
JOURS = 61                                   # 1er octobre -> 30 novembre 2026
CATEGORIES = ["electronique", "maison", "mode", "sport", "livres", "beaute", "jouets", "alimentation"]
PRIX_MOYEN = {"electronique": 180, "maison": 60, "mode": 45, "sport": 55, "livres": 18,
              "beaute": 25, "jouets": 30, "alimentation": 12}
PRODUIT_CHAUD = 42                           # produit visé par le scénario skew (P00042)


def ids(prefixe, nombres, largeur):
    return np.char.add(prefixe, np.char.zfill(nombres.astype(str), largeur))


# --------------------------------------------------------------------------- référentiels
def generer_clients(n, graine):
    r = np.random.default_rng(graine)
    num = np.arange(1, n + 1)
    debut = pd.Timestamp("2024-01-01").value // 10**9
    fin = pd.Timestamp("2026-09-30").value // 10**9
    inscription = pd.to_datetime(r.integers(debut, fin, n), unit="s")
    return pd.DataFrame({
        "user_id": ids("U", num, 6),
        "date_inscription": inscription.strftime("%Y-%m-%d"),
        "ville": r.choice(["Nantes", "Rennes", "Angers", "Paris", "Lyon", "Bordeaux", "Lille", "Brest"], n,
                          p=[.25, .12, .08, .2, .1, .1, .08, .07]),
        "segment": r.choice(["standard", "premium"], n, p=[.85, .15]),
    })


def generer_produits(n, graine):
    r = np.random.default_rng(graine + 1)
    num = np.arange(1, n + 1)
    cat = r.choice(CATEGORIES, n)
    moyen = np.array([PRIX_MOYEN[c] for c in cat])
    prix = np.round(moyen * r.lognormal(0, 0.45, n), 2)
    return pd.DataFrame({"product_id": ids("P", num, 5), "categorie": cat, "prix": np.maximum(prix, 0.99)})


# --------------------------------------------------------------------------- historique
def generer_historique(a):
    t0 = time.time()
    r = np.random.default_rng(a.graine + 2)
    n_cli = max(100, int(100_000 * a.echelle))
    n_prod = max(50, int(10_000 * a.echelle))
    n_int = max(1000, int(5_000_000 * a.echelle))
    n_cmd = max(100, int(500_000 * a.echelle))
    os.makedirs(a.sortie, exist_ok=True)

    clients = generer_clients(n_cli, a.graine)
    produits = generer_produits(n_prod, a.graine)
    prix = produits["prix"].to_numpy()
    # popularité des produits : loi de Zipf douce (quelques produits très vus)
    poids = 1.0 / np.arange(1, n_prod + 1) ** 0.6
    poids = r.permutation(poids)
    poids /= poids.sum()
    # activité des clients : quelques clients très actifs
    act = r.gamma(0.8, 1.0, n_cli)
    act /= act.sum()

    # ---- commandes et lignes de commande
    cmd_client = r.choice(n_cli, n_cmd, p=act)
    cmd_ts = DEBUT + pd.to_timedelta(r.integers(0, JOURS * 86400, n_cmd), unit="s")
    cmd_ts = cmd_ts.sort_values()
    cmd_client = cmd_client[np.argsort(r.random(n_cmd))]          # décorrèle client et date
    nb_lignes = r.choice([1, 2, 3, 4], n_cmd, p=[.5, .3, .15, .05])
    idx_cmd = np.repeat(np.arange(n_cmd), nb_lignes)
    lig_prod = r.choice(n_prod, idx_cmd.size, p=poids)
    lig_qte = r.choice([1, 1, 1, 2, 3], idx_cmd.size)
    lig_prix = prix[lig_prod]
    montant = np.bincount(idx_cmd, weights=lig_qte * lig_prix, minlength=n_cmd).round(2)
    statut = r.choice(["payee", "en_attente", "annulee", "remboursee"], n_cmd, p=[.86, .05, .06, .03])

    num_cmd = np.arange(1, n_cmd + 1)
    commandes = pd.DataFrame({
        "order_id": ids("O", num_cmd, 7),
        "user_id": clients["user_id"].to_numpy()[cmd_client],
        "montant": montant,
        "statut": statut,
        "date_commande": cmd_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "nb_articles": nb_lignes,
    })
    lignes = pd.DataFrame({
        "order_id": commandes["order_id"].to_numpy()[idx_cmd],
        "product_id": produits["product_id"].to_numpy()[lig_prod],
        "quantite": lig_qte,
        "prix_unitaire": lig_prix,
    })

    # ---- paiements : exactement un par commande, cohérent en montant et en date
    pay_statut = np.where(statut == "payee", "valide",
                 np.where(statut == "remboursee", "rembourse",
                 np.where(statut == "annulee", "echoue", "en_cours")))
    delai = pd.to_timedelta(r.integers(5, 600, n_cmd), unit="s")
    paiements = pd.DataFrame({
        "payment_id": ids("PAY", num_cmd, 7),
        "order_id": commandes["order_id"],
        "montant": montant,
        "statut": pay_statut,
        "moyen": r.choice(["carte", "paypal", "virement"], n_cmd, p=[.75, .2, .05]),
        "date_paiement": (cmd_ts + delai).strftime("%Y-%m-%d %H:%M:%S"),
    })

    # ---- interactions : sessions de vues et paniers, plus un achat par commande
    n_achat = n_cmd
    n_autres = n_int - n_achat
    lg_moy = 8
    n_sess = max(1, n_autres // lg_moy)
    lg = r.geometric(1 / lg_moy, n_sess)
    lg = np.round(lg * n_autres / lg.sum()).astype(int)
    lg[0] += n_autres - lg.sum()
    lg = np.maximum(lg, 0)
    sess_client = r.choice(n_cli, n_sess, p=act)
    sess_debut = r.integers(0, JOURS * 86400 - 3600, n_sess)
    idx_s = np.repeat(np.arange(n_sess), lg)
    n_autres = idx_s.size
    pas = r.exponential(45, n_autres)
    # horodatage croissant dans chaque session
    cum = np.cumsum(pas)
    depart = np.repeat(np.concatenate([[0], np.cumsum(lg)[:-1]]), lg)
    cum = cum - np.concatenate([[0], cum])[depart]
    ev_sec = sess_debut[idx_s] + cum.astype(np.int64)
    ev_type = r.choice(["view", "add_to_cart", "remove_from_cart"], n_autres, p=[.86, .11, .03])
    ev_prod = r.choice(n_prod, n_autres, p=poids)
    ev_client = sess_client[idx_s]
    ev_sess = ids("S", idx_s + 1, 8)
    ev_order = np.full(n_autres, "", dtype=object)

    # achats : rattachés à une session dédiée et à la commande correspondante
    a_sec = ((cmd_ts - DEBUT).total_seconds()).to_numpy().astype(np.int64)
    first_line = np.concatenate([[0], np.cumsum(nb_lignes)[:-1]])
    inter = pd.DataFrame({
        "user_id_n": np.concatenate([ev_client, cmd_client]),
        "product_n": np.concatenate([ev_prod, lig_prod[first_line]]),
        "session_id": np.concatenate([ev_sess, ids("S", n_sess + np.arange(1, n_achat + 1), 8)]),
        "event_type": np.concatenate([ev_type, np.full(n_achat, "purchase")]),
        "sec": np.concatenate([ev_sec, a_sec]),
        "order_id": np.concatenate([ev_order, commandes["order_id"].to_numpy()]),
    })
    inter = inter.sort_values("sec", kind="stable").reset_index(drop=True)
    n_tot = len(inter)

    # scénario skew : une fraction des vues bascule sur un seul produit
    if a.skew > 0:
        cible = int(round(a.skew * n_tot))
        vues = np.flatnonzero(inter["event_type"].to_numpy() == "view")
        choisis = r.choice(vues, min(cible, vues.size), replace=False)
        inter.loc[choisis, "product_n"] = min(PRODUIT_CHAUD, n_prod) - 1

    # réception : délai normal de 0 à 3 s, événements tardifs de 2 à 30 minutes
    recep = r.integers(0, 4, n_tot)
    tard = r.random(n_tot) < a.tardifs
    recep[tard] = r.integers(120, 1800, tard.sum())
    ev_ts = DEBUT + pd.to_timedelta(inter["sec"], unit="s")
    ing_ts = ev_ts + pd.to_timedelta(recep, unit="s")
    interactions = pd.DataFrame({
        "event_id": ids("E", np.arange(1, n_tot + 1), 9),
        "user_id": clients["user_id"].to_numpy()[inter["user_id_n"].to_numpy()],
        "product_id": produits["product_id"].to_numpy()[inter["product_n"].to_numpy()],
        "session_id": inter["session_id"],
        "event_type": inter["event_type"],
        "event_ts": ev_ts.dt.strftime("%Y-%m-%d %H:%M:%S"),
        "ingestion_ts": ing_ts.dt.strftime("%Y-%m-%d %H:%M:%S"),
        "order_id": inter["order_id"],
    })

    # données invalides (marquées nulle part : à vous de les détecter)
    def abimer(df, frac, regles):
        k = int(frac * len(df))
        if k == 0:
            return df, 0
        cibles = r.choice(len(df), k, replace=False)
        quelle = r.integers(0, len(regles), k)
        for i, (col, val) in enumerate(regles):
            sel = cibles[quelle == i]
            df[col] = df[col].astype(object)
            df.loc[sel, col] = val
        return df, k

    interactions, k_i = abimer(interactions, a.invalides, [
        ("user_id", None), ("product_id", "P99999"), ("event_type", "VIEW?"), ("event_ts", "2026-13-45 99:00:00")])
    commandes, k_c = abimer(commandes, a.invalides, [("user_id", None), ("montant", -1.0)])
    paiements, k_p = abimer(paiements, a.invalides, [("montant", None), ("order_id", "O9999999")])

    # doublons : réémission de lignes identiques (même identifiant)
    def doubler(df, frac):
        k = int(frac * len(df))
        if k == 0:
            return df, 0
        extra = df.iloc[r.choice(len(df), k, replace=False)]
        return pd.concat([df, extra]).sort_index(kind="stable").reset_index(drop=True), k

    interactions, d_i = doubler(interactions, a.doublons)
    commandes, d_c = doubler(commandes, a.doublons)
    paiements, d_p = doubler(paiements, a.doublons)

    # écriture
    def ecrire(df, nom, morceaux=1):
        if a.format == "parquet":
            if morceaux == 1:
                df.to_parquet(os.path.join(a.sortie, nom + ".parquet"), index=False)
            else:
                os.makedirs(os.path.join(a.sortie, nom), exist_ok=True)
                for j, part in enumerate(np.array_split(np.arange(len(df)), morceaux)):
                    df.iloc[part].to_parquet(os.path.join(a.sortie, nom, f"part-{j:05d}.parquet"), index=False)
        else:
            if morceaux == 1:
                df.to_csv(os.path.join(a.sortie, nom + ".csv"), index=False)
            else:
                os.makedirs(os.path.join(a.sortie, nom), exist_ok=True)
                for j, part in enumerate(np.array_split(np.arange(len(df)), morceaux)):
                    df.iloc[part].to_csv(os.path.join(a.sortie, nom, f"part-{j:05d}.csv"), index=False)

    ecrire(clients, "clients")
    ecrire(produits, "produits")
    ecrire(commandes, "commandes")
    ecrire(lignes, "lignes_commande")
    ecrire(paiements, "paiements")
    ecrire(interactions, "interactions", morceaux=max(1, len(interactions) // 1_000_000))

    resume = {
        "graine": a.graine, "echelle": a.echelle, "skew": a.skew, "tardifs": a.tardifs,
        "doublons": a.doublons, "invalides": a.invalides,
        "periode": [str(DEBUT.date()), str((DEBUT + pd.Timedelta(days=JOURS - 1)).date())],
        "lignes": {"clients": len(clients), "produits": len(produits), "interactions": len(interactions),
                   "commandes": len(commandes), "lignes_commande": len(lignes), "paiements": len(paiements)},
        "injectes": {"doublons": {"interactions": d_i, "commandes": d_c, "paiements": d_p},
                     "invalides": {"interactions": k_i, "commandes": k_c, "paiements": k_p},
                     "tardifs_interactions": int(tard.sum())},
        "produit_chaud": f"P{min(PRODUIT_CHAUD, n_prod):05d}" if a.skew > 0 else None,
        "duree_generation_s": round(time.time() - t0, 1),
    }
    with open(os.path.join(a.sortie, "_resume.json"), "w") as f:
        json.dump(resume, f, indent=2, ensure_ascii=False)
    print(json.dumps(resume, indent=2, ensure_ascii=False))


# --------------------------------------------------------------------------- flux
class Sortie:
    def __init__(self, a):
        self.a = a
        if a.cible == "kafka":
            try:
                from kafka import KafkaProducer
            except ImportError:
                sys.exit("Installer le client : pip install kafka-python-ng")
            self.p = KafkaProducer(bootstrap_servers=a.serveur, acks="all", linger_ms=20,
                                   key_serializer=lambda k: k.encode(),
                                   value_serializer=lambda v: json.dumps(v).encode())
        else:
            self.tampon = {"clicks": [], "orders": [], "payments": []}
            for t in self.tampon:
                os.makedirs(os.path.join(a.sortie_flux, t), exist_ok=True)
            self.n_fichier = 0

    def envoyer(self, topic, cle, valeur):
        valeur["ts_envoi"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        if self.a.cible == "kafka":
            self.p.send(topic, key=cle, value=valeur)
        else:
            self.tampon[topic].append(valeur)

    def vider(self):
        if self.a.cible == "kafka":
            self.p.flush()
            return
        for t, lignes in self.tampon.items():
            if not lignes:
                continue
            dossier = os.path.join(self.a.sortie_flux, t)
            tmp = os.path.join(dossier, f".tmp-{self.n_fichier:07d}.json")
            with open(tmp, "w") as f:
                f.write("\n".join(json.dumps(l) for l in lignes) + "\n")
            os.rename(tmp, os.path.join(dossier, f"lot-{self.n_fichier:07d}.json"))   # écriture atomique
            lignes.clear()
        self.n_fichier += 1


def flux(a):
    r = np.random.default_rng(a.graine + 99)
    n_cli = max(100, int(100_000 * a.echelle))
    n_prod = max(50, int(10_000 * a.echelle))
    clients = generer_clients(n_cli, a.graine)["user_id"].to_numpy()
    prod = generer_produits(n_prod, a.graine)
    prod_id, prix = prod["product_id"].to_numpy(), prod["prix"].to_numpy()
    sortie = Sortie(a)
    n_ev = n_cmd = 0
    en_attente = []                                     # paiements à émettre plus tard
    debut = time.time()
    seconde = 0
    print(f"Flux : scénario {a.scenario}, débit {a.debit}/s, cible {a.cible}, durée {a.duree or 'illimitée'} s")
    try:
        while not a.duree or seconde < a.duree:
            debit = a.debit
            if a.scenario == "pic" and a.duree:
                debit = int(a.debit * (1 + 9 * seconde / a.duree))       # de 1x à 10x
            elif a.scenario == "pic":
                debit = int(a.debit * (1 + seconde // 30))              # +1x toutes les 30 s
            maintenant = datetime.now(timezone.utc)
            for _ in range(debit):
                n_ev += 1
                ts = maintenant
                if a.scenario in ("tardifs", "mix") and r.random() < 0.05:
                    ts = maintenant - timedelta(seconds=int(r.integers(120, 900)))
                if a.scenario in ("skew", "mix") and r.random() < 0.4:
                    p = min(PRODUIT_CHAUD, n_prod) - 1
                else:
                    p = int(r.integers(n_prod))
                u = clients[int(r.integers(n_cli))]
                ev = {"event_id": f"F{a.graine}-{n_ev:09d}", "user_id": u, "product_id": prod_id[p],
                      "session_id": f"FS-{u}-{seconde // 600}",
                      "event_type": str(r.choice(["view", "add_to_cart", "purchase"], p=[.88, .09, .03])),
                      "event_ts": ts.isoformat(timespec="milliseconds")}
                if a.scenario in ("invalides", "mix") and r.random() < 0.02:
                    ev[str(r.choice(["user_id", "product_id", "event_ts"]))] = None
                sortie.envoyer("clicks", u, ev)
                if a.scenario in ("doublons", "mix") and r.random() < 0.03:
                    sortie.envoyer("clicks", u, dict(ev))                   # réémission
                if ev["event_type"] == "purchase":
                    n_cmd += 1
                    oid = f"FO{a.graine}-{n_cmd:08d}"
                    q = int(r.integers(1, 3))
                    m = round(float(prix[p]) * q, 2)
                    sortie.envoyer("orders", oid, {"order_id": oid, "user_id": u, "product_id": prod_id[p],
                                                   "quantite": q, "montant": m, "statut": "creee",
                                                   "event_ts": ev["event_ts"]})
                    en_attente.append((seconde + int(r.integers(1, 6)), oid, m))
            # paiements arrivés à échéance (1 à 5 s après la commande)
            prets = [x for x in en_attente if x[0] <= seconde]
            en_attente = [x for x in en_attente if x[0] > seconde]
            for _, oid, m in prets:
                pay = {"payment_id": "PAY-" + oid, "order_id": oid, "montant": m,
                       "statut": "valide" if r.random() < 0.93 else "echoue",
                       "event_ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds")}
                sortie.envoyer("payments", oid, pay)
                if a.scenario in ("doublons", "mix") and r.random() < 0.05:
                    sortie.envoyer("payments", oid, dict(pay))
            sortie.vider()
            seconde += 1
            if seconde % 10 == 0:
                print(f"  {seconde:>5} s  {n_ev:>9} clics  {n_cmd:>7} commandes  débit visé {debit}/s", flush=True)
            attente = debut + seconde - time.time()
            if attente > 0:
                time.sleep(attente)
            elif attente < -2:
                print(f"  attention : retard de {-attente:.1f} s, le producteur ne suit pas le débit visé")
    except KeyboardInterrupt:
        pass
    sortie.vider()
    print(f"Terminé : {n_ev} clics, {n_cmd} commandes en {time.time() - debut:.0f} s")


def main():
    p = argparse.ArgumentParser(description="Générateur du projet final Données distribuées")
    p.add_argument("--graine", type=int, default=42)
    p.add_argument("--echelle", type=float, default=0.1, help="1 = volumes cibles du sujet (5 M interactions)")
    p.add_argument("--sortie", default="donnees_brutes")
    p.add_argument("--format", choices=["csv", "parquet"], default="csv")
    p.add_argument("--skew", type=float, default=0.0, help="part des interactions sur P00042 (ex. 0.4)")
    p.add_argument("--tardifs", type=float, default=0.02, help="part d'interactions reçues 2 à 30 min en retard")
    p.add_argument("--doublons", type=float, default=0.01)
    p.add_argument("--invalides", type=float, default=0.005)
    p.add_argument("--flux", action="store_true", help="mode streaming")
    p.add_argument("--cible", choices=["kafka", "fichiers"], default="kafka")
    p.add_argument("--serveur", default="localhost:9092")
    p.add_argument("--sortie-flux", default="flux")
    p.add_argument("--debit", type=int, default=100, help="clics par seconde")
    p.add_argument("--duree", type=int, default=0, help="secondes (0 = jusqu'à Ctrl+C)")
    p.add_argument("--scenario", default="normal",
                   choices=["normal", "pic", "skew", "tardifs", "doublons", "invalides", "mix"])
    a = p.parse_args()
    flux(a) if a.flux else generer_historique(a)


if __name__ == "__main__":
    main()
