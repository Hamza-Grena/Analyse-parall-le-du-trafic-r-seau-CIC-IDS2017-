"""
Projet 06 - Analyse des mesures du banc d'essai
Lit banc_essai/mesures_brutes.csv et produit tableaux + graphiques dans banc_essai/.

    python analyse_resultats.py
"""
import json
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ICI = Path(__file__).resolve().parent
DOSSIER = ICI / "banc_essai"
PHASES = ["t_chargement", "t_statistiques", "t_detection"]


# ------------------------------------------------------------------
# 1. Agregation : mediane des repetitions (la chauffe est ecartee)
# ------------------------------------------------------------------
def charger():
    brut = pd.read_csv(DOSSIER / "mesures_brutes.csv")
    echecs = brut[brut["statut"] != "ok"][["facteur", "version", "coeurs", "statut"]].drop_duplicates()
    ok = brut[(brut["statut"] == "ok") & (~brut["chauffe"].astype(str).str.lower().eq("true"))]
    num = ["flux", "paquets", *PHASES, "t_traitement", "t_demarrage", "t_bout_en_bout", "paquets_par_s"]
    ok = ok.astype({c: float for c in num})
    g = ok.groupby(["facteur", "version", "coeurs"])
    agg = g[num].median()
    agg["ecart_type"] = g["t_traitement"].std()
    agg["n_rep"] = g.size()
    agg["valide"] = g["valide"].agg(lambda v: "" if v.isna().all() else bool(v.astype(str).eq("True").all()))
    return agg.reset_index(), echecs


def indicateurs(agg):
    sp = agg[agg["version"] == "spark"].copy()
    pdx = agg[agg["version"] == "pandas"].set_index("facteur")["t_traitement"]
    t1 = sp[sp["coeurs"] == 1].set_index("facteur")["t_traitement"]

    sp["speedup"] = sp["facteur"].map(t1) / sp["t_traitement"]            # Spark(1) / Spark(p)
    sp["efficacite"] = sp["speedup"] / sp["coeurs"]
    sp["gain_vs_pandas"] = sp["facteur"].map(pdx) / sp["t_traitement"]    # pandas / Spark(p)
    return sp


def ajuster_amdahl(sp):
    """T(p) = a + b/p  (regression lineaire de T sur 1/p)  ->  f = b / (a + b)."""
    res = {}
    for fac, g in sp.groupby("facteur"):
        if g["coeurs"].nunique() < 2:
            continue
        b, a = np.polyfit(1 / g["coeurs"], g["t_traitement"], 1)
        f = b / (a + b) if a + b > 0 else np.nan
        res[int(fac)] = {"f": float(np.clip(f, 0, 1)), "speedup_max": float(1 / (1 - f)) if f < 1 else np.inf}
    return res


# ------------------------------------------------------------------
# 2. Graphiques
# ------------------------------------------------------------------
def graphiques(agg, sp, amdahl):
    facteurs = sorted(agg["facteur"].unique())
    couleurs = dict(zip(facteurs, plt.cm.viridis(np.linspace(0, 0.85, len(facteurs)))))
    pmax = int(sp["coeurs"].max()) if len(sp) else 1

    # a) Temps de traitement selon le nombre de coeurs
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for fac in facteurs:
        g = sp[sp["facteur"] == fac]
        ax.errorbar(g["coeurs"], g["t_traitement"], yerr=g["ecart_type"], marker="o",
                    capsize=3, color=couleurs[fac], label=f"Spark x{fac}")
        p = agg[(agg["facteur"] == fac) & (agg["version"] == "pandas")]
        if len(p):
            ax.axhline(p["t_traitement"].iloc[0], ls="--", color=couleurs[fac], alpha=0.7)
    ax.set_xlabel("Nombre de coeurs"); ax.set_ylabel("Temps de traitement (s)")
    ax.set_xticks(sorted(sp["coeurs"].unique())); ax.set_yscale("log"); ax.grid(alpha=0.3)
    ax.set_title("Temps de traitement (pointilles : pandas sequentiel)"); ax.legend()
    fig.tight_layout(); fig.savefig(DOSSIER / "1_temps_vs_coeurs.png", dpi=150); plt.close(fig)

    # b) Speedup + ideal + Amdahl ajuste
    fig, ax = plt.subplots(figsize=(7, 4.5))
    ps = np.linspace(1, pmax, 100)
    ax.plot(ps, ps, "k--", alpha=0.5, label="ideal (S = p)")
    for fac in facteurs:
        g = sp[sp["facteur"] == fac]
        ax.plot(g["coeurs"], g["speedup"], marker="o", color=couleurs[fac], label=f"mesure x{fac}")
        if fac in amdahl:
            f = amdahl[fac]["f"]
            ax.plot(ps, 1 / ((1 - f) + f / ps), ":", color=couleurs[fac],
                    label=f"Amdahl x{fac} (f = {f:.2f})")
    ax.set_xlabel("Nombre de coeurs p"); ax.set_ylabel("Speedup S(p) = T(1) / T(p)")
    ax.set_title("Acceleration de Spark (passage a l'echelle fort)"); ax.grid(alpha=0.3)
    ax.legend(fontsize=8)
    fig.tight_layout(); fig.savefig(DOSSIER / "2_speedup.png", dpi=150); plt.close(fig)

    # c) Efficacite
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for fac in facteurs:
        g = sp[sp["facteur"] == fac]
        ax.plot(g["coeurs"], 100 * g["efficacite"], marker="o", color=couleurs[fac], label=f"x{fac}")
    ax.axhline(100, ls="--", color="k", alpha=0.5)
    ax.set_xlabel("Nombre de coeurs p"); ax.set_ylabel("Efficacite E(p) (%)")
    ax.set_ylim(0, 110); ax.set_title("Efficacite parallele"); ax.grid(alpha=0.3); ax.legend()
    fig.tight_layout(); fig.savefig(DOSSIER / "3_efficacite.png", dpi=150); plt.close(fig)

    # d) Debit selon la taille des donnees : le point de croisement
    fig, ax = plt.subplots(figsize=(7, 4.5))
    p = agg[agg["version"] == "pandas"].sort_values("flux")
    if len(p):
        ax.plot(p["flux"], p["paquets_par_s"], "k--o", label="pandas (1 coeur)")
    for c in sorted(sp["coeurs"].unique()):
        g = sp[sp["coeurs"] == c].sort_values("flux")
        ax.plot(g["flux"], g["paquets_par_s"], marker="o", label=f"Spark {c} coeur(s)")
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_xlabel("Nombre de flux traites"); ax.set_ylabel("Debit (paquets/s)")
    ax.set_title("Debit selon la taille des donnees"); ax.grid(alpha=0.3, which="both"); ax.legend(fontsize=8)
    fig.tight_layout(); fig.savefig(DOSSIER / "4_debit_vs_taille.png", dpi=150); plt.close(fig)

    # e) Decomposition par phase sur le plus gros jeu
    fac = max(facteurs)
    g = agg[agg["facteur"] == fac].sort_values(["version", "coeurs"], ascending=[True, True])
    etiquettes = [("pandas" if v == "pandas" else f"Spark {c}c") for v, c in zip(g["version"], g["coeurs"])]
    fig, ax = plt.subplots(figsize=(7, 4.5))
    bas = np.zeros(len(g))
    for ph, nom in zip(PHASES, ["chargement + nettoyage", "statistiques", "detection"]):
        ax.bar(etiquettes, g[ph], bottom=bas, label=nom); bas += g[ph].to_numpy()
    ax.set_ylabel("Temps (s)"); ax.set_title(f"Repartition du temps par phase (jeu x{fac})")
    ax.legend(); ax.grid(alpha=0.3, axis="y")
    fig.tight_layout(); fig.savefig(DOSSIER / "5_phases.png", dpi=150); plt.close(fig)

    # f) Passage a l'echelle faible : donnees x p avec p coeurs
    diag = sp[sp["facteur"] == sp["coeurs"]].sort_values("coeurs")
    if len(diag) >= 2:
        t11 = diag["t_traitement"].iloc[0]
        fig, ax = plt.subplots(figsize=(7, 4.5))
        ax.plot(diag["coeurs"], 100 * t11 / diag["t_traitement"], marker="o")
        ax.axhline(100, ls="--", color="k", alpha=0.5)
        ax.set_xlabel("p (coeurs) = facteur de taille des donnees"); ax.set_ylabel("Efficacite faible (%)")
        ax.set_ylim(0, 110); ax.set_title("Passage a l'echelle faible : T(x1, 1 coeur) / T(xp, p coeurs)")
        ax.grid(alpha=0.3)
        fig.tight_layout(); fig.savefig(DOSSIER / "6_echelle_faible.png", dpi=150); plt.close(fig)


# ------------------------------------------------------------------
# 3. Programme principal
# ------------------------------------------------------------------
def main():
    agg, echecs = charger()
    sp = indicateurs(agg)
    amdahl = ajuster_amdahl(sp)

    pd.set_option("display.width", 160)
    pd.set_option("display.float_format", "{:.3f}".format)
    machine = DOSSIER / "machine.json"
    if machine.exists():
        print("=== Machine ===\n" + json.dumps(json.loads(machine.read_text(encoding="utf-8")), indent=2, ensure_ascii=False))

    tab = agg.merge(sp[["facteur", "version", "coeurs", "speedup", "efficacite", "gain_vs_pandas"]],
                    on=["facteur", "version", "coeurs"], how="left")
    colonnes = ["facteur", "version", "coeurs", "flux", "t_traitement", "ecart_type", "t_bout_en_bout",
                "paquets_par_s", "speedup", "efficacite", "gain_vs_pandas", "valide", "n_rep"]
    tab = tab[colonnes].sort_values(["facteur", "version", "coeurs"])
    tab.to_csv(DOSSIER / "tableau_synthese.csv", index=False)
    print("\n=== Tableau de synthese (medianes) ===")
    print(tab.to_string(index=False))

    print("\n=== Loi d'Amdahl ajustee (Spark) ===")
    for fac, r in amdahl.items():
        print(f"  x{fac:<3d} fraction parallelisable f = {r['f']:.3f}  ->  speedup maximal ~ {r['speedup_max']:.1f}")

    print("\n=== Spark contre pandas (meilleure configuration Spark) ===")
    for fac, g in sp.groupby("facteur"):
        meilleur = g.loc[g["t_traitement"].idxmin()]
        gain = meilleur["gain_vs_pandas"]
        verdict = ("pandas echoue / absent" if pd.isna(gain)
                   else f"Spark {'PLUS RAPIDE' if gain > 1 else 'plus lent'} (x{gain:.2f})")
        print(f"  x{fac:<3d} {int(meilleur['flux']):>12,d} flux : {verdict} avec {int(meilleur['coeurs'])} coeurs")

    if len(echecs):
        print("\n=== Echecs ===\n" + echecs.to_string(index=False))

    graphiques(agg, sp, amdahl)
    print(f"\nGraphiques et tableau enregistres dans : {DOSSIER}")


if __name__ == "__main__":
    main()
