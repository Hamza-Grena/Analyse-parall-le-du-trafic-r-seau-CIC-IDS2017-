"""
Projet 06 - Analyse parallele du trafic reseau
Version SEQUENTIELLE de reference (pandas, 1 coeur)

Donnees : CIC-IDS2017, version TrafficLabelling (CSV de flux).
Utilisation :
    python analyse_sequentielle.py                 -> tous les CSV du dossier "donnees"
    python analyse_sequentielle.py f1.csv f2.csv   -> fichiers choisis
"""
import sys
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd

# ------------------------------------------------------------------
# 1. Parametres (a ajuster et a justifier dans le rapport)
# ------------------------------------------------------------------
ICI = Path(__file__).resolve().parent
DOSSIER_DONNEES = ICI / "donnees"
DOSSIER_RESULTATS = ICI / "resultats_sequentiel"

FENETRE = "1min"          # les horodatages CIC-IDS2017 sont a la minute
SEUIL_SCAN_PORTS = 100    # ports distincts par IP source et par fenetre
K_SIGMA = 3               # pic si valeur > moyenne + K_SIGMA * ecart-type
PORTS_BRUTE_FORCE = [21, 22]   # FTP, SSH
SEUIL_BRUTE_FORCE = 50    # connexions par IP source, par port et par fenetre

COLONNES = [
    "Source IP", "Destination IP", "Source Port", "Destination Port",
    "Protocol", "Timestamp", "Flow Duration",
    "Total Fwd Packets", "Total Backward Packets",
    "Total Length of Fwd Packets", "Total Length of Bwd Packets", "Label",
]
NUMERIQUES = [
    "Source Port", "Destination Port", "Protocol", "Flow Duration",
    "Total Fwd Packets", "Total Backward Packets",
    "Total Length of Fwd Packets", "Total Length of Bwd Packets",
]
PROTOCOLES = {6: "TCP", 17: "UDP", 1: "ICMP"}


# ------------------------------------------------------------------
# 2. Chargement et nettoyage
# ------------------------------------------------------------------
def charger(fichiers):
    morceaux = []
    for f in fichiers:
        df = pd.read_csv(
            f,
            encoding="latin-1",                       # certains fichiers ne sont pas UTF-8
            low_memory=False,
            usecols=lambda c: c.strip() in COLONNES,  # noms de colonnes avec espaces
        )
        df.columns = df.columns.str.strip()
        morceaux.append(df)
    return pd.concat(morceaux, ignore_index=True)


def nettoyer(df):
    df = df.dropna(subset=["Source IP", "Destination IP", "Timestamp", "Label"]).copy()

    # Valeurs numeriques : "Infinity", textes parasites -> NaN -> lignes supprimees
    for c in NUMERIQUES:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df.replace([np.inf, -np.inf], np.nan).dropna(subset=NUMERIQUES)
    df[NUMERIQUES] = df[NUMERIQUES].astype("int64")

    # Horodatage : formats melanges selon les jours, horloge 12 h sans AM/PM.
    # Le trafic est enregistre de 8 h a 17 h : une heure < 8 est donc l'apres-midi.
    ts = pd.to_datetime(df["Timestamp"], format="mixed", dayfirst=True, errors="coerce")
    ts = ts.where(ts.dt.hour >= 8, ts + pd.Timedelta(hours=12))
    df["Timestamp"] = ts
    df = df.dropna(subset=["Timestamp"])

    df["Label"] = df["Label"].astype(str).str.strip()
    df["Paquets"] = df["Total Fwd Packets"] + df["Total Backward Packets"]
    df["Octets"] = df["Total Length of Fwd Packets"] + df["Total Length of Bwd Packets"]
    df["Fenetre"] = df["Timestamp"].dt.floor(FENETRE)
    return df


# ------------------------------------------------------------------
# 3. Statistiques descriptives
# ------------------------------------------------------------------
def statistiques(df):
    s = {}
    s["volume"] = pd.DataFrame({
        "valeur": [len(df), int(df["Paquets"].sum()), int(df["Octets"].sum())]
    }, index=["flux", "paquets", "octets"])

    proto = df.groupby("Protocol").agg(
        flux=("Paquets", "size"), paquets=("Paquets", "sum"), octets=("Octets", "sum"))
    proto.index = [PROTOCOLES.get(p, f"Autre ({p})") for p in proto.index]
    s["protocoles"] = proto.sort_values("flux", ascending=False)

    s["top_ip_sources"] = df.groupby("Source IP").agg(
        flux=("Paquets", "size"), octets=("Octets", "sum")).nlargest(10, "flux")
    s["top_ip_destinations"] = df.groupby("Destination IP").agg(
        flux=("Paquets", "size"), octets=("Octets", "sum")).nlargest(10, "flux")
    s["top_ports_destination"] = (
        df["Destination Port"].value_counts().head(10).rename_axis("port").to_frame("flux"))
    s["labels"] = df["Label"].value_counts().rename_axis("label").to_frame("flux")
    return s


# ------------------------------------------------------------------
# 4. Detection d'anomalies
# ------------------------------------------------------------------
def detecter_scans(df):
    """IP source qui touche plus de SEUIL_SCAN_PORTS ports distincts dans une fenetre."""
    ports = df.groupby(["Source IP", "Fenetre"])["Destination Port"].nunique()
    return ports[ports > SEUIL_SCAN_PORTS].reset_index(name="ports_distincts")


def detecter_pics(df):
    """Fenetres dont le nombre de paquets depasse moyenne + K_SIGMA * ecart-type."""
    serie = df.groupby("Fenetre").agg(flux=("Paquets", "size"), paquets=("Paquets", "sum"))
    seuil = serie["paquets"].mean() + K_SIGMA * serie["paquets"].std()
    return serie, serie[serie["paquets"] > seuil], seuil


def detecter_brute_force(df):
    """Nombreuses connexions vers FTP/SSH depuis une meme IP dans une fenetre."""
    sous = df[df["Destination Port"].isin(PORTS_BRUTE_FORCE)]
    n = sous.groupby(["Source IP", "Destination Port", "Fenetre"]).size()
    return n[n > SEUIL_BRUTE_FORCE].reset_index(name="connexions")


def evaluer_scans(df, suspects):
    """Evaluation au niveau du flux : un flux est 'predit scan' si (IP source, fenetre) est en alerte."""
    alertes = suspects[["Source IP", "Fenetre"]].assign(alerte=1)
    m = df[["Source IP", "Fenetre", "Label"]].merge(alertes, on=["Source IP", "Fenetre"], how="left")
    predit = m["alerte"].notna()
    vrai = m["Label"].str.contains("PortScan", case=False)

    vp = int((predit & vrai).sum())
    fp = int((predit & ~vrai).sum())
    fn = int((~predit & vrai).sum())
    vn = int((~predit & ~vrai).sum())
    precision = vp / (vp + fp) if vp + fp else 0.0
    rappel = vp / (vp + fn) if vp + fn else 0.0
    f1 = 2 * precision * rappel / (precision + rappel) if precision + rappel else 0.0
    return {"VP": vp, "FP": fp, "FN": fn, "VN": vn,
            "precision": round(precision, 4), "rappel": round(rappel, 4), "F1": round(f1, 4)}


# ------------------------------------------------------------------
# 5. Programme principal (avec chronometrage par phase)
# ------------------------------------------------------------------
def main():
    fichiers = [Path(a) for a in sys.argv[1:]] or sorted(DOSSIER_DONNEES.glob("*.csv"))
    if not fichiers:
        sys.exit(f"Aucun CSV trouve. Placez les fichiers dans : {DOSSIER_DONNEES}")

    temps = {}
    t = time.perf_counter()
    df = nettoyer(charger(fichiers))
    temps["chargement_nettoyage"] = time.perf_counter() - t

    t = time.perf_counter()
    stats = statistiques(df)
    temps["statistiques"] = time.perf_counter() - t

    t = time.perf_counter()
    scans = detecter_scans(df)
    serie, pics, seuil_pic = detecter_pics(df)
    brute = detecter_brute_force(df)
    temps["detection"] = time.perf_counter() - t

    temps["total"] = sum(temps.values())
    evaluation = evaluer_scans(df, scans)   # hors chronometre : ce n'est pas du traitement

    n_flux, n_paquets = len(df), int(df["Paquets"].sum())
    debit = {"flux_par_s": n_flux / temps["total"], "paquets_par_s": n_paquets / temps["total"]}

    # ---- Affichage ----
    pd.set_option("display.width", 140)
    print(f"\nFichiers : {[f.name for f in fichiers]}")
    for nom, table in stats.items():
        print(f"\n=== {nom} ===\n{table.to_string()}")
    print(f"\n=== Scans de ports detectes ({len(scans)} alertes) ===\n{scans.head(20).to_string()}")
    print(f"\n=== Pics de trafic (seuil = {seuil_pic:,.0f} paquets/{FENETRE}) ===\n{pics.to_string()}")
    print(f"\n=== Brute force FTP/SSH ({len(brute)} alertes) ===\n{brute.head(20).to_string()}")
    print(f"\n=== Evaluation de la detection de scans ===\n{evaluation}")
    print("\n=== Temps (s) ===")
    for k, v in temps.items():
        print(f"  {k:22s} {v:8.3f}")
    print(f"  Debit : {debit['flux_par_s']:,.0f} flux/s  |  {debit['paquets_par_s']:,.0f} paquets/s")

    # ---- Sauvegarde (servira a valider la version parallele) ----
    DOSSIER_RESULTATS.mkdir(exist_ok=True)
    for nom, table in stats.items():
        table.to_csv(DOSSIER_RESULTATS / f"{nom}.csv")
    scans.to_csv(DOSSIER_RESULTATS / "alertes_scans.csv", index=False)
    pics.to_csv(DOSSIER_RESULTATS / "pics.csv")
    serie.to_csv(DOSSIER_RESULTATS / "trafic_par_fenetre.csv")
    brute.to_csv(DOSSIER_RESULTATS / "alertes_brute_force.csv", index=False)
    with open(DOSSIER_RESULTATS / "mesures.json", "w", encoding="utf-8") as f:
        json.dump({"fichiers": [f.name for f in fichiers], "flux": n_flux, "paquets": n_paquets,
                   "temps_s": temps, "debit": debit, "evaluation_scans": evaluation,
                   "parametres": {"fenetre": FENETRE, "seuil_scan_ports": SEUIL_SCAN_PORTS,
                                  "k_sigma": K_SIGMA, "seuil_brute_force": SEUIL_BRUTE_FORCE}},
                  f, indent=2, ensure_ascii=False)
    print(f"\nResultats enregistres dans : {DOSSIER_RESULTATS}")


if __name__ == "__main__":
    main()
