"""
Projet 06 - Visualisation des resultats d'analyse du trafic
Lit les resultats d'une analyse (sequentielle par defaut) et produit :
  - des graphiques PNG dans "visualisation/"
  - un rapport HTML autonome "visualisation/rapport.html" (tableaux + graphiques + performances)

    python visualisation.py              -> resultats_sequentiel
    python visualisation.py parallele    -> resultats_parallele
"""
import base64
import json
import sys
from pathlib import Path

import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ICI = Path(__file__).resolve().parent
SORTIE = ICI / "visualisation"
BANC = ICI / "banc_essai"

SERVICES = {20: "FTP-data", 21: "FTP", 22: "SSH", 23: "Telnet", 25: "SMTP", 53: "DNS", 80: "HTTP",
            88: "Kerberos", 110: "POP3", 123: "NTP", 137: "NetBIOS", 139: "NetBIOS", 143: "IMAP",
            389: "LDAP", 443: "HTTPS", 445: "SMB", 465: "SMTPS", 993: "IMAPS", 3268: "LDAP-GC",
            3389: "RDP", 8080: "HTTP-alt"}
BLEU, ROUGE, GRIS = "#2b6cb0", "#c53030", "#718096"


def style(ax, titre, xl="", yl=""):
    ax.set_title(titre, fontsize=11, loc="left")
    ax.set_xlabel(xl); ax.set_ylabel(yl)
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(alpha=0.3, axis="y")


def sauver(fig, nom):
    fig.tight_layout()
    fig.savefig(SORTIE / nom, dpi=150)
    plt.close(fig)
    return nom


# ------------------------------------------------------------------
# Graphiques d'analyse du trafic
# ------------------------------------------------------------------
def g_protocoles(res):
    t = pd.read_csv(res / "protocoles.csv", index_col=0)
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    for ax, col, titre in zip(axes, ["flux", "octets"], ["Nombre de flux", "Volume (octets)"]):
        ax.bar(t.index.astype(str), t[col], color=BLEU)
        style(ax, f"{titre} par protocole")
        ax.set_yscale("log")
    return sauver(fig, "protocoles.png")


def g_top_ip(res):
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    for ax, fichier, titre in zip(axes, ["top_ip_sources.csv", "top_ip_destinations.csv"],
                                  ["Top 10 IP sources", "Top 10 IP destinations"]):
        t = pd.read_csv(res / fichier, index_col=0).iloc[::-1]
        ax.barh(t.index.astype(str), t["flux"], color=BLEU)
        style(ax, f"{titre} (en flux)", "Nombre de flux")
        ax.grid(alpha=0.3, axis="x"); ax.grid(False, axis="y")
    return sauver(fig, "top_ip.png")


def g_ports(res):
    t = pd.read_csv(res / "top_ports_destination.csv", index_col=0)
    noms = [f"{p}\n{SERVICES.get(int(p), '?')}" for p in t.index]
    fig, ax = plt.subplots(figsize=(9, 3.8))
    ax.bar(noms, t["flux"], color=BLEU)
    style(ax, "Top 10 ports de destination", "", "Nombre de flux")
    return sauver(fig, "ports.png")


def g_trafic(res, k_sigma):
    s = pd.read_csv(res / "trafic_par_fenetre.csv", index_col=0, parse_dates=True).sort_index()
    seuil = s["paquets"].mean() + k_sigma * s["paquets"].std()
    pics = s[s["paquets"] > seuil]
    fig, ax = plt.subplots(figsize=(11, 4))
    ax.plot(s.index, s["paquets"], color=BLEU, lw=1, label="paquets par minute")
    ax.axhline(seuil, color=GRIS, ls="--", label=f"seuil moyenne + {k_sigma} sigma")
    ax.scatter(pics.index, pics["paquets"], color=ROUGE, zorder=3, label=f"pics detectes ({len(pics)})")
    style(ax, "Trafic dans le temps et pics detectes", "Heure", "Paquets / minute")
    ax.legend(frameon=False)
    return sauver(fig, "trafic_temps.png")


def g_scans(res, seuil_scan):
    a = pd.read_csv(res / "alertes_scans.csv", parse_dates=["Fenetre"])
    if a.empty:
        return None
    fig, ax = plt.subplots(figsize=(11, 4))
    for ip, g in a.groupby("Source IP"):
        ax.scatter(g["Fenetre"], g["ports_distincts"], s=18, label=ip)
    ax.axhline(seuil_scan, color=GRIS, ls="--", label=f"seuil ({seuil_scan} ports)")
    ax.set_yscale("log")
    style(ax, "Alertes de scan : ports distincts par IP source et par minute", "Heure", "Ports distincts")
    ax.legend(frameon=False, fontsize=8, ncol=2)
    return sauver(fig, "scans.png")


def g_labels(res):
    t = pd.read_csv(res / "labels.csv", index_col=0).iloc[::-1]
    couleurs = [GRIS if l.upper() == "BENIGN" else ROUGE for l in t.index]
    fig, ax = plt.subplots(figsize=(8, max(2.5, 0.4 * len(t))))
    ax.barh(t.index.astype(str), t["flux"], color=couleurs)
    ax.set_xscale("log")
    style(ax, "Verite terrain : flux par etiquette", "Nombre de flux (echelle log)")
    return sauver(fig, "labels.png")


# ------------------------------------------------------------------
# Rapport HTML autonome
# ------------------------------------------------------------------
def img(nom, dossier=SORTIE):
    if not nom or not (dossier / nom).exists():
        return ""
    b64 = base64.b64encode((dossier / nom).read_bytes()).decode()
    return f'<img src="data:image/png;base64,{b64}" alt="{nom}">'


def tableau(df, n=15):
    return df.head(n).to_html(border=0, classes="t", float_format=lambda x: f"{x:,.3f}")


def rapport_html(res, m, graphes):
    ev = m.get("evaluation_scans", {})
    tps = m.get("temps_s", {})
    kpi = [("Flux analyses", f"{m['flux']:,}"), ("Paquets", f"{m['paquets']:,}"),
           ("Temps de traitement", f"{tps.get('total', 0):.2f} s"),
           ("Debit", f"{m['debit']['paquets_par_s']:,.0f} paquets/s"),
           ("Precision scans", f"{ev.get('precision', 0):.3f}"), ("Rappel scans", f"{ev.get('rappel', 0):.3f}")]
    cartes = "".join(f'<div class="k"><span>{a}</span><b>{b}</b></div>' for a, b in kpi)

    alertes_scan = pd.read_csv(res / "alertes_scans.csv")
    pics = pd.read_csv(res / "pics.csv")
    brute = pd.read_csv(res / "alertes_brute_force.csv")

    perf = ""
    if (BANC / "tableau_synthese.csv").exists():
        synth = pd.read_csv(BANC / "tableau_synthese.csv")
        perf = ("<h2>4. Performances : sequentiel contre parallele</h2>"
                + tableau(synth, 50)
                + "".join(img(f, BANC) for f in ["1_temps_vs_coeurs.png", "2_speedup.png",
                                                  "3_efficacite.png", "4_debit_vs_taille.png",
                                                  "5_phases.png", "6_echelle_faible.png"]))

    html = f"""<!doctype html><html lang="fr"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Analyse du trafic reseau</title><style>
body{{font-family:Segoe UI,Arial,sans-serif;max-width:1100px;margin:auto;padding:16px;color:#1a202c;background:#fff}}
h1{{color:{BLEU}}} h2{{border-bottom:2px solid {BLEU};padding-bottom:4px;margin-top:36px}}
.kpi{{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:10px}}
.k{{background:#ebf4ff;border-radius:8px;padding:10px}} .k span{{display:block;font-size:12px;color:#4a5568}}
.k b{{font-size:20px}} img{{max-width:100%;margin:10px 0}}
table.t{{border-collapse:collapse;font-size:13px;margin:8px 0}} .t th,.t td{{padding:4px 10px;border-bottom:1px solid #e2e8f0;text-align:right}}
.t th{{background:#f7fafc}}
</style></head><body>
<h1>Analyse parallele du trafic reseau</h1>
<p>Fichiers analyses : {", ".join(m.get("fichiers", []))}</p>
<div class="kpi">{cartes}</div>
<h2>1. Vue d'ensemble du trafic</h2>
{img(graphes.get("labels"))}{img(graphes.get("protocoles"))}
{tableau(pd.read_csv(res / "protocoles.csv", index_col=0))}
<h2>2. Qui parle a qui ?</h2>
{img(graphes.get("top_ip"))}{img(graphes.get("ports"))}
<h2>3. Anomalies detectees</h2>
<h3>Pics de trafic ({len(pics)})</h3>{img(graphes.get("trafic"))}{tableau(pics)}
<h3>Scans de ports ({len(alertes_scan)} alertes)</h3>{img(graphes.get("scans"))}{tableau(alertes_scan)}
<p>Evaluation : {ev}</p>
<h3>Brute force FTP/SSH ({len(brute)} alertes)</h3>{tableau(brute) if len(brute) else "<p>Aucune alerte.</p>"}
{perf}
</body></html>"""
    (SORTIE / "rapport.html").write_text(html, encoding="utf-8")


def main():
    version = sys.argv[1] if len(sys.argv) > 1 else "sequentiel"
    res = ICI / f"resultats_{version}"
    fichiers_json = sorted(res.glob("mesures*.json"))
    if not fichiers_json:
        sys.exit(f"Pas de resultats dans {res} : lancez d'abord l'analyse {version}.")
    m = json.loads(fichiers_json[-1].read_text(encoding="utf-8"))
    params = m.get("parametres", {})
    SORTIE.mkdir(exist_ok=True)

    graphes = {"protocoles": g_protocoles(res), "top_ip": g_top_ip(res), "ports": g_ports(res),
               "trafic": g_trafic(res, params.get("k_sigma", 3)),
               "scans": g_scans(res, params.get("seuil_scan_ports", 100)), "labels": g_labels(res)}
    rapport_html(res, m, graphes)
    print(f"Graphiques et rapport enregistres dans : {SORTIE}")
    print(f"Ouvrez {SORTIE / 'rapport.html'} dans votre navigateur.")


if __name__ == "__main__":
    main()
