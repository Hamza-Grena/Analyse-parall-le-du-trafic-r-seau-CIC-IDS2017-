"""
Projet 06 - Banc d'essai experimental
Lance automatiquement la version sequentielle (pandas) et la version parallele (Spark)
pour plusieurs tailles de donnees et plusieurs nombres de coeurs, avec repetitions.

    python banc_essai.py                                   -> configuration par defaut
    python banc_essai.py --facteurs 1 2 4 8 --coeurs 1 2 4 8 --repetitions 5
    python banc_essai.py --rapide                          -> petit essai pour verifier que tout marche

Chaque mesure est AJOUTEE au fichier banc_essai/mesures_brutes.csv des qu'elle est terminee :
si le banc est interrompu, rien n'est perdu.
"""
import argparse
import csv
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ICI = Path(__file__).resolve().parent
DOSSIER_DONNEES = ICI / "donnees"
DOSSIER_BANC = ICI / "banc_essai"
DOSSIER_JEUX = ICI / "jeux_bench"
FICHIER_BRUT = DOSSIER_BANC / "mesures_brutes.csv"
DELAI_MAX = 3600    # secondes par execution ; au-dela on note "echec (temps)"

CHAMPS = ["horodatage", "facteur", "flux", "paquets", "version", "coeurs", "repetition",
          "chauffe", "statut", "t_chargement", "t_statistiques", "t_detection",
          "t_traitement", "t_demarrage", "t_bout_en_bout", "paquets_par_s", "valide"]


# ------------------------------------------------------------------
# 1. Jeux de donnees de tailles croissantes (x1, x2, x4, x8 ...)
# ------------------------------------------------------------------
def preparer_jeu(facteur, fichiers_base):
    """Cree un dossier contenant 'facteur' copies des fichiers de base.
    On utilise des liens physiques (aucun espace disque supplementaire sous NTFS) ;
    a defaut, une vraie copie."""
    dossier = DOSSIER_JEUX / f"x{facteur}"
    dossier.mkdir(parents=True, exist_ok=True)
    cibles = []
    for i in range(facteur):
        for f in fichiers_base:
            cible = dossier / f"copie{i:02d}_{f.name}"
            if not cible.exists():
                try:
                    os.link(f, cible)
                except OSError:
                    shutil.copy2(f, cible)
            cibles.append(cible)
    return cibles


# ------------------------------------------------------------------
# 2. Une execution = un processus Python neuf (pas de cache partage entre essais)
# ------------------------------------------------------------------
def executer(version, coeurs, fichiers):
    if version == "pandas":
        cmd = [sys.executable, str(ICI / "analyse_sequentielle.py"), *map(str, fichiers)]
        sortie_json = ICI / "resultats_sequentiel" / "mesures.json"
    else:
        cmd = [sys.executable, str(ICI / "analyse_parallele.py"), str(coeurs), *map(str, fichiers)]
        sortie_json = ICI / "resultats_parallele" / f"mesures_{coeurs}_coeurs.json"
    if sortie_json.exists():
        sortie_json.unlink()

    env = {**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUTF8": "1"}
    t0 = time.perf_counter()
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=DELAI_MAX,
                           encoding="utf-8", errors="replace", env=env)
    except subprocess.TimeoutExpired:
        return {"statut": "echec (temps)"}
    bout_en_bout = time.perf_counter() - t0

    journal = DOSSIER_BANC / "journaux" / f"{version}_{coeurs}c_{datetime.now():%H%M%S}.log"
    journal.parent.mkdir(parents=True, exist_ok=True)
    journal.write_text(r.stdout + "\n--- ERREURS ---\n" + r.stderr, encoding="utf-8")

    if r.returncode != 0 or not sortie_json.exists():
        memoire = "MemoryError" in r.stderr or "OutOfMemory" in r.stderr
        return {"statut": "echec (memoire)" if memoire else f"echec (voir {journal.name})"}

    with open(sortie_json, encoding="utf-8") as f:
        m = json.load(f)
    t = m["temps_s"]
    valide = m.get("validation")
    return {
        "statut": "ok", "flux": m["flux"], "paquets": m["paquets"],
        "t_chargement": t["chargement_nettoyage"], "t_statistiques": t["statistiques"],
        "t_detection": t["detection"], "t_traitement": t["total"],
        "t_demarrage": m.get("temps_demarrage_s", 0.0), "t_bout_en_bout": bout_en_bout,
        "paquets_par_s": m["debit"]["paquets_par_s"],
        "valide": "" if valide is None else all(valide.values()),
    }


def enregistrer(ligne):
    nouveau = not FICHIER_BRUT.exists()
    with open(FICHIER_BRUT, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CHAMPS)
        if nouveau:
            w.writeheader()
        w.writerow({k: ligne.get(k, "") for k in CHAMPS})


def decrire_machine():
    info = {"date": datetime.now().isoformat(timespec="seconds"),
            "systeme": f"{platform.system()} {platform.release()}",
            "processeur": platform.processor(),
            "coeurs_logiques": os.cpu_count(), "python": platform.python_version()}
    try:
        import psutil
        info["coeurs_physiques"] = psutil.cpu_count(logical=False)
        info["memoire_Go"] = round(psutil.virtual_memory().total / 1e9, 1)
    except ImportError:
        pass
    try:
        import pandas, pyspark
        info["pandas"], info["pyspark"] = pandas.__version__, pyspark.__version__
    except ImportError:
        pass
    return info


# ------------------------------------------------------------------
# 3. Plan d'experience
# ------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--facteurs", type=int, nargs="+", default=[1, 2, 4, 8])
    ap.add_argument("--coeurs", type=int, nargs="+", default=[1, 2, 4, 8])
    ap.add_argument("--repetitions", type=int, default=5)
    ap.add_argument("--sans-pandas", action="store_true", help="ne mesure que Spark")
    ap.add_argument("--rapide", action="store_true", help="essai : x1 et x2, 1 et 2 coeurs, 2 repetitions")
    a = ap.parse_args()
    if a.rapide:
        a.facteurs, a.coeurs, a.repetitions = [1, 2], [1, 2], 2

    base = sorted(DOSSIER_DONNEES.glob("*.csv"))
    if not base:
        sys.exit(f"Aucun CSV dans {DOSSIER_DONNEES}")
    max_c = os.cpu_count() or 1
    coeurs = [c for c in a.coeurs if c <= max_c]
    if len(coeurs) < len(a.coeurs):
        print(f"Attention : la machine n'a que {max_c} coeurs logiques -> coeurs testes : {coeurs}")

    DOSSIER_BANC.mkdir(exist_ok=True)
    with open(DOSSIER_BANC / "machine.json", "w", encoding="utf-8") as f:
        json.dump({**decrire_machine(), "fichiers_base": [b.name for b in base],
                   "facteurs": a.facteurs, "coeurs": coeurs, "repetitions": a.repetitions},
                  f, indent=2, ensure_ascii=False)

    versions = ([] if a.sans_pandas else [("pandas", 1)]) + [("spark", c) for c in coeurs]
    total = len(a.facteurs) * len(versions) * (a.repetitions + 1)
    n = 0
    debut = time.perf_counter()
    for facteur in a.facteurs:
        fichiers = preparer_jeu(facteur, base)
        # pandas d'abord : il sert de reference de validation.
        # S'il echoue (memoire), on mesure Spark quand meme : c'est tout l'interet.
        for version, c in versions:
            for rep in range(a.repetitions + 1):
                n += 1
                chauffe = rep == 0            # premiere execution "a froid" : ecartee de l'analyse
                print(f"[{n:3d}/{total}] x{facteur:<3d} {version:6s} {c} coeur(s) "
                      f"{'chauffe' if chauffe else f'rep {rep}'} ...", end=" ", flush=True)
                res = executer(version, c, fichiers)
                print(res["statut"] if res["statut"] != "ok"
                      else f"{res['t_traitement']:.2f} s (bout en bout {res['t_bout_en_bout']:.1f} s)")
                enregistrer({"horodatage": datetime.now().isoformat(timespec="seconds"),
                             "facteur": facteur, "version": version, "coeurs": c,
                             "repetition": rep, "chauffe": chauffe, **res})
                if res["statut"] != "ok":
                    break                     # inutile de repeter un echec
    print(f"\nBanc termine en {(time.perf_counter() - debut) / 60:.1f} min -> {FICHIER_BRUT}")
    print("Etape suivante : python analyse_resultats.py")


if __name__ == "__main__":
    main()
