"""
Projet 06 - Analyse parallele du trafic reseau
Version PARALLELE (PySpark, mode local sur p coeurs)

Utilisation :
    python analyse_parallele.py 4                  -> 4 coeurs, tous les CSV du dossier "donnees"
    python analyse_parallele.py 8 f1.csv f2.csv    -> 8 coeurs, fichiers choisis
"""
import os
import sys
import json
import time
from pathlib import Path

# Sous Windows, Spark doit savoir quel Python lancer pour ses "workers"
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# Si le nom de la machine contient un "_", Spark echoue a parser son URL RPC
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

from pyspark.sql import SparkSession, functions as F

# ------------------------------------------------------------------
# 1. Parametres : IDENTIQUES a la version sequentielle
# ------------------------------------------------------------------
ICI = Path(__file__).resolve().parent
DOSSIER_DONNEES = ICI / "donnees"
DOSSIER_RESULTATS = ICI / "resultats_parallele"
DOSSIER_REFERENCE = ICI / "resultats_sequentiel"

FENETRE = "1 minute"
SEUIL_SCAN_PORTS = 100
K_SIGMA = 3
PORTS_BRUTE_FORCE = [21, 22]
SEUIL_BRUTE_FORCE = 50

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
# 2. Session Spark : le "driver" et p "executors" (ici : p threads)
# ------------------------------------------------------------------
def creer_session(p):
    return (SparkSession.builder
            .appName(f"Trafic-reseau-{p}-coeurs")
            .master(f"local[{p}]")                          # p coeurs
            .config("spark.sql.shuffle.partitions", str(4 * p))  # 200 par defaut : trop pour 1 machine
            .config("spark.sql.ansi.enabled", "false")      # valeur invalide -> null au lieu d'erreur
            .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
            .config("spark.driver.memory", "4g")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


# ------------------------------------------------------------------
# 3. Chargement et nettoyage (transformations : rien n'est calcule ici)
# ------------------------------------------------------------------
def charger(spark, fichiers):
    brut = (spark.read
            .option("header", True)
            .option("encoding", "ISO-8859-1")   # = latin-1
            .option("inferSchema", False)       # pas de passe supplementaire sur les donnees
            .csv([str(f) for f in fichiers]))
    # Noms de colonnes avec espaces -> on selectionne et on renomme
    garder = [F.col(f"`{c}`").alias(c.strip()) for c in brut.columns if c.strip() in COLONNES]
    return brut.select(*garder)


def nettoyer(df):
    df = df.dropna(subset=["Source IP", "Destination IP", "Timestamp", "Label"])

    # "Infinity" -> cast en double donne +inf ; texte invalide -> null
    for c in NUMERIQUES:
        df = df.withColumn(c, F.col(c).cast("double"))
    cond = None
    for c in NUMERIQUES:
        ok = F.col(c).isNotNull() & ~F.isnan(c) & (F.abs(F.col(c)) != float("inf"))
        cond = ok if cond is None else cond & ok
    df = df.filter(cond)
    for c in NUMERIQUES:
        df = df.withColumn(c, F.col(c).cast("long"))

    # Horodatage : deux formats selon les fichiers + horloge 12 h sans AM/PM
    ts_txt = F.trim(F.col("Timestamp"))
    ts = F.coalesce(F.to_timestamp(ts_txt, "d/M/yyyy H:mm:ss"),
                    F.to_timestamp(ts_txt, "d/M/yyyy H:mm"))
    ts = F.when(F.hour(ts) < 8, ts + F.expr("INTERVAL 12 HOURS")).otherwise(ts)
    df = df.withColumn("Timestamp", ts).dropna(subset=["Timestamp"])

    return (df.withColumn("Label", F.trim("Label"))
              .withColumn("Paquets", F.col("Total Fwd Packets") + F.col("Total Backward Packets"))
              .withColumn("Octets", F.col("Total Length of Fwd Packets") + F.col("Total Length of Bwd Packets"))
              .withColumn("Fenetre", F.date_trunc("minute", "Timestamp")))


# ------------------------------------------------------------------
# 4. Statistiques : chaque .toPandas() est une ACTION qui declenche le calcul.
#    Les resultats sont petits (quelques lignes) : on les rapatrie sur le driver.
# ------------------------------------------------------------------
def statistiques(df):
    s = {}
    v = df.agg(F.count("*").alias("flux"), F.sum("Paquets").alias("paquets"),
               F.sum("Octets").alias("octets")).first()
    s["volume"] = {"flux": v["flux"], "paquets": v["paquets"], "octets": v["octets"]}

    proto = (df.groupBy("Protocol")
               .agg(F.count("*").alias("flux"), F.sum("Paquets").alias("paquets"),
                    F.sum("Octets").alias("octets"))
               .orderBy(F.desc("flux")).toPandas())
    proto["Protocol"] = [PROTOCOLES.get(p, f"Autre ({p})") for p in proto["Protocol"]]
    s["protocoles"] = proto.set_index("Protocol")

    for cle, col in [("top_ip_sources", "Source IP"), ("top_ip_destinations", "Destination IP")]:
        s[cle] = (df.groupBy(col)
                    .agg(F.count("*").alias("flux"), F.sum("Octets").alias("octets"))
                    .orderBy(F.desc("flux")).limit(10).toPandas().set_index(col))

    s["top_ports_destination"] = (df.groupBy(F.col("Destination Port").alias("port"))
                                    .agg(F.count("*").alias("flux"))
                                    .orderBy(F.desc("flux")).limit(10).toPandas().set_index("port"))
    s["labels"] = (df.groupBy(F.col("Label").alias("label")).agg(F.count("*").alias("flux"))
                     .orderBy(F.desc("flux")).toPandas().set_index("label"))
    return s


# ------------------------------------------------------------------
# 5. Detection d'anomalies
# ------------------------------------------------------------------
def detecter_scans(df):
    # groupBy -> SHUFFLE : tous les flux d'une meme (IP, fenetre) arrivent dans la meme
    # partition, donc countDistinct est EXACT (le piege du nunique distribue est evite).
    return (df.groupBy("Source IP", "Fenetre")
              .agg(F.countDistinct("Destination Port").alias("ports_distincts"))
              .filter(F.col("ports_distincts") > SEUIL_SCAN_PORTS))


def detecter_pics(df):
    serie = (df.groupBy("Fenetre")
               .agg(F.count("*").alias("flux"), F.sum("Paquets").alias("paquets"))
               .cache())
    # mean et stddev sont fusionnables : chaque partition envoie (n, somme, somme des carres)
    st = serie.agg(F.mean("paquets").alias("m"), F.stddev("paquets").alias("s")).first()
    seuil = st["m"] + K_SIGMA * st["s"]
    pics = serie.filter(F.col("paquets") > seuil).orderBy("Fenetre").toPandas().set_index("Fenetre")
    serie_pd = serie.orderBy("Fenetre").toPandas().set_index("Fenetre")
    serie.unpersist()
    return serie_pd, pics, seuil


def detecter_brute_force(df):
    return (df.filter(F.col("Destination Port").isin(PORTS_BRUTE_FORCE))
              .groupBy("Source IP", "Destination Port", "Fenetre")
              .agg(F.count("*").alias("connexions"))
              .filter(F.col("connexions") > SEUIL_BRUTE_FORCE))


def evaluer_scans(df, scans):
    # Petite table d'alertes -> "broadcast join" : copiee vers chaque executor, pas de shuffle
    alertes = scans.select("Source IP", "Fenetre").withColumn("alerte", F.lit(1))
    m = df.select("Source IP", "Fenetre", "Label").join(F.broadcast(alertes),
                                                        ["Source IP", "Fenetre"], "left")
    predit = F.col("alerte").isNotNull()
    vrai = F.lower("Label").contains("portscan")
    r = m.agg(
        F.sum((predit & vrai).cast("long")).alias("VP"),
        F.sum((predit & ~vrai).cast("long")).alias("FP"),
        F.sum((~predit & vrai).cast("long")).alias("FN"),
        F.sum((~predit & ~vrai).cast("long")).alias("VN")).first().asDict()
    r = {k: int(v or 0) for k, v in r.items()}
    vp, fp, fn = r["VP"], r["FP"], r["FN"]
    precision = vp / (vp + fp) if vp + fp else 0.0
    rappel = vp / (vp + fn) if vp + fn else 0.0
    f1 = 2 * precision * rappel / (precision + rappel) if precision + rappel else 0.0
    r.update(precision=round(precision, 4), rappel=round(rappel, 4), F1=round(f1, 4))
    return r


# ------------------------------------------------------------------
# 6. Validation : la version parallele doit trouver les MEMES resultats
# ------------------------------------------------------------------
def valider(volume, evaluation, scans_pd):
    ref = DOSSIER_REFERENCE / "mesures.json"
    if not ref.exists():
        print("\n(Validation ignoree : lancez d'abord la version sequentielle.)")
        return None
    with open(ref, encoding="utf-8") as f:
        seq = json.load(f)
    controles = {
        "nombre de flux": seq["flux"] == volume["flux"],
        "nombre de paquets": seq["paquets"] == volume["paquets"],
        "evaluation des scans": all(seq["evaluation_scans"][k] == evaluation[k]
                                    for k in ["VP", "FP", "FN", "VN"]),
    }
    alertes_ref = DOSSIER_REFERENCE / "alertes_scans.csv"
    if alertes_ref.exists():
        import pandas as pd
        a = pd.read_csv(alertes_ref)
        controles["alertes de scan"] = (
            set(zip(a["Source IP"], a["ports_distincts"]))
            == set(zip(scans_pd["Source IP"], scans_pd["ports_distincts"])))
    print("\n=== Validation contre la version sequentielle ===")
    for k, ok in controles.items():
        print(f"  {k:22s} {'OK' if ok else 'DIFFERENT !'}")
    return controles


# ------------------------------------------------------------------
# 7. Programme principal
# ------------------------------------------------------------------
def main():
    p = int(sys.argv[1]) if len(sys.argv) > 1 else os.cpu_count()
    fichiers = [Path(a) for a in sys.argv[2:]] or sorted(DOSSIER_DONNEES.glob("*.csv"))
    if not fichiers:
        sys.exit(f"Aucun CSV trouve. Placez les fichiers dans : {DOSSIER_DONNEES}")

    t = time.perf_counter()
    spark = creer_session(p)
    spark.sparkContext.setLogLevel("ERROR")
    t_demarrage = time.perf_counter() - t     # surcout du parallele, mesure a part

    temps = {}
    t = time.perf_counter()
    df = nettoyer(charger(spark, fichiers)).cache()
    n_flux = df.count()                       # ACTION : force la lecture + mise en cache
    temps["chargement_nettoyage"] = time.perf_counter() - t
    n_partitions = df.rdd.getNumPartitions()

    t = time.perf_counter()
    stats = statistiques(df)
    temps["statistiques"] = time.perf_counter() - t

    t = time.perf_counter()
    scans = detecter_scans(df).cache()
    scans_pd = scans.orderBy("Source IP", "Fenetre").toPandas()
    serie, pics, seuil_pic = detecter_pics(df)
    brute_pd = detecter_brute_force(df).toPandas()
    temps["detection"] = time.perf_counter() - t

    temps["total"] = sum(temps.values())
    evaluation = evaluer_scans(df, scans)   # hors chronometre

    n_paquets = int(stats["volume"]["paquets"])
    debit = {"flux_par_s": n_flux / temps["total"], "paquets_par_s": n_paquets / temps["total"]}

    # ---- Affichage ----
    import pandas as pd
    pd.set_option("display.width", 140)
    print(f"\nCoeurs : {p}  |  Partitions des donnees : {n_partitions}  |  Fichiers : {[f.name for f in fichiers]}")
    for nom, table in stats.items():
        if nom != "volume":
            print(f"\n=== {nom} ===\n{table.to_string()}")
    print(f"\n=== volume ===\n{stats['volume']}")
    print(f"\n=== Scans de ports detectes ({len(scans_pd)} alertes) ===\n{scans_pd.head(20).to_string()}")
    print(f"\n=== Pics de trafic (seuil = {seuil_pic:,.0f} paquets/minute) ===\n{pics.to_string()}")
    print(f"\n=== Brute force FTP/SSH ({len(brute_pd)} alertes) ===\n{brute_pd.head(20).to_string()}")
    print(f"\n=== Evaluation de la detection de scans ===\n{evaluation}")
    print("\n=== Temps (s) ===")
    print(f"  {'demarrage Spark':22s} {t_demarrage:8.3f}   (non inclus dans le total)")
    for k, v in temps.items():
        print(f"  {k:22s} {v:8.3f}")
    print(f"  Debit : {debit['flux_par_s']:,.0f} flux/s  |  {debit['paquets_par_s']:,.0f} paquets/s")

    validation = valider(stats["volume"], evaluation, scans_pd)

    # ---- Sauvegarde (avec pandas : evite les soucis d'ecriture Hadoop sous Windows) ----
    DOSSIER_RESULTATS.mkdir(exist_ok=True)
    for nom, table in stats.items():
        if nom != "volume":
            table.to_csv(DOSSIER_RESULTATS / f"{nom}.csv")
    scans_pd.to_csv(DOSSIER_RESULTATS / "alertes_scans.csv", index=False)
    pics.to_csv(DOSSIER_RESULTATS / "pics.csv")
    serie.to_csv(DOSSIER_RESULTATS / "trafic_par_fenetre.csv")
    brute_pd.to_csv(DOSSIER_RESULTATS / "alertes_brute_force.csv", index=False)
    with open(DOSSIER_RESULTATS / f"mesures_{p}_coeurs.json", "w", encoding="utf-8") as f:
        json.dump({"coeurs": p, "partitions": n_partitions, "fichiers": [f.name for f in fichiers],
                   "flux": n_flux, "paquets": n_paquets, "temps_demarrage_s": t_demarrage,
                   "temps_s": temps, "debit": debit, "evaluation_scans": evaluation,
                   "validation": validation}, f, indent=2, ensure_ascii=False, default=str)
    print(f"\nResultats enregistres dans : {DOSSIER_RESULTATS}")
    spark.stop()


if __name__ == "__main__":
    main()
