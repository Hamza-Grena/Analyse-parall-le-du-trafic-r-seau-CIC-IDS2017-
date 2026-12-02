"""
Projet 06 - Etude de la QUALITE de detection (precision / rappel)
Reutilise le chargement et le nettoyage de la version sequentielle.

    python etude_detection.py              -> tous les CSV du dossier "donnees"
    python etude_detection.py f1.csv ...   -> fichiers choisis

Produit dans "etude_detection/" :
    scans_seuils.csv / scans_seuils.png   : precision, rappel, F1 selon le seuil et la fenetre
    pics_methodes.csv / pics_methodes.png : moyenne+k.sigma  vs  mediane+k.MAD
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from analyse_sequentielle import charger, nettoyer, DOSSIER_DONNEES

ICI = Path(__file__).resolve().parent
SORTIE = ICI / "etude_detection"

SEUILS_SCAN = [5, 10, 20, 50, 100, 200, 500, 1000]
FENETRES_SCAN = ["1min", "5min", "15min"]
VALEURS_K = [1, 2, 3, 4, 5, 6]
PART_ATTAQUE = 0.5   # une fenetre est "vraiment attaquee" si >= 50 % de ses flux sont DoS/DDoS


def metriques(predit, vrai):
    vp = int((predit & vrai).sum()); fp = int((predit & ~vrai).sum()); fn = int((~predit & vrai).sum())
    p = vp / (vp + fp) if vp + fp else 0.0
    r = vp / (vp + fn) if vp + fn else 0.0
    f1 = 2 * p * r / (p + r) if p + r else 0.0
    return {"VP": vp, "FP": fp, "FN": fn, "precision": p, "rappel": r, "F1": f1}


# ------------------------------------------------------------------
# 1. Scans : balayage du seuil et de la taille de fenetre
# ------------------------------------------------------------------
def etude_scans(df):
    vrai = df["Label"].str.contains("PortScan", case=False).to_numpy()
    lignes = []
    for fen in FENETRES_SCAN:
        cle_fen = df["Timestamp"].dt.floor(fen)
        # nombre de ports distincts de la (IP, fenetre) a laquelle appartient chaque flux
        ports = df.groupby([df["Source IP"], cle_fen])["Destination Port"].transform("nunique").to_numpy()
        for s in SEUILS_SCAN:
            lignes.append({"fenetre": fen, "seuil": s, **metriques(ports > s, vrai)})
    return pd.DataFrame(lignes)


# ------------------------------------------------------------------
# 2. Pics : methode classique contre methode robuste
# ------------------------------------------------------------------
def etude_pics(df):
    attaque = df["Label"].str.contains("DoS", case=False)     # DoS et DDoS
    serie = df.assign(attaque=attaque).groupby("Fenetre").agg(
        paquets=("Paquets", "sum"), part_attaque=("attaque", "mean"))
    vrai = (serie["part_attaque"] >= PART_ATTAQUE).to_numpy()
    x = serie["paquets"].to_numpy(dtype=float)

    moy, ecart = x.mean(), x.std(ddof=1)
    med = np.median(x)
    mad = 1.4826 * np.median(np.abs(x - med))   # MAD ramene a l'echelle d'un ecart-type
    lignes = []
    for k in VALEURS_K:
        lignes.append({"methode": "moyenne + k.sigma", "k": k, "seuil": moy + k * ecart,
                       **metriques(x > moy + k * ecart, vrai)})
        lignes.append({"methode": "mediane + k.MAD", "k": k, "seuil": med + k * mad,
                       **metriques(x > med + k * mad, vrai)})
    return pd.DataFrame(lignes), int(vrai.sum()), len(x)


# ------------------------------------------------------------------
# 3. Graphiques
# ------------------------------------------------------------------
def tracer_scans(res):
    fig, axes = plt.subplots(1, 3, figsize=(14, 4), sharey=True)
    for ax, m in zip(axes, ["precision", "rappel", "F1"]):
        for fen, g in res.groupby("fenetre", sort=False):
            ax.plot(g["seuil"], g[m], marker="o", label=f"fenetre {fen}")
        ax.set_xscale("log"); ax.set_title(m.capitalize()); ax.set_xlabel("Seuil (ports distincts)")
        ax.grid(alpha=0.3)
    axes[0].set_ylabel("Score"); axes[0].legend()
    fig.suptitle("Detection de scans de ports : effet du seuil et de la fenetre")
    fig.tight_layout(); fig.savefig(SORTIE / "scans_seuils.png", dpi=150); plt.close(fig)


def tracer_pics(res):
    fig, axes = plt.subplots(1, 2, figsize=(10, 4), sharey=True)
    for ax, m in zip(axes, ["precision", "rappel"]):
        for meth, g in res.groupby("methode", sort=False):
            ax.plot(g["k"], g[m], marker="o", label=meth)
        ax.set_title(m.capitalize()); ax.set_xlabel("k"); ax.grid(alpha=0.3)
    axes[0].set_ylabel("Score"); axes[0].legend()
    fig.suptitle("Detection de pics : methode classique vs robuste")
    fig.tight_layout(); fig.savefig(SORTIE / "pics_methodes.png", dpi=150); plt.close(fig)


def main():
    fichiers = [Path(a) for a in sys.argv[1:]] or sorted(DOSSIER_DONNEES.glob("*.csv"))
    if not fichiers:
        sys.exit(f"Aucun CSV trouve dans {DOSSIER_DONNEES}")
    df = nettoyer(charger(fichiers))
    SORTIE.mkdir(exist_ok=True)
    pd.set_option("display.width", 140)
    pd.set_option("display.float_format", "{:.3f}".format)

    scans = etude_scans(df)
    scans.to_csv(SORTIE / "scans_seuils.csv", index=False)
    tracer_scans(scans)
    print("\n=== Scans : precision / rappel selon seuil et fenetre ===")
    print(scans.to_string(index=False))
    meilleur = scans.loc[scans["F1"].idxmax()]
    print(f"\nMeilleur F1 = {meilleur['F1']:.3f}  (fenetre {meilleur['fenetre']}, seuil {meilleur['seuil']})")

    pics, n_vrais, n_fen = etude_pics(df)
    pics.to_csv(SORTIE / "pics_methodes.csv", index=False)
    tracer_pics(pics)
    print(f"\n=== Pics : {n_vrais} fenetres reellement attaquees sur {n_fen} ===")
    print(pics.to_string(index=False))

    print(f"\nTableaux et graphiques enregistres dans : {SORTIE}")


if __name__ == "__main__":
    main()
