"""
Projet 06 - Interface web locale
Lance les scripts du projet depuis le navigateur et affiche leur sortie et leurs resultats.

    python interface.py                    -> http://127.0.0.1:8000 (ouvre le navigateur)
    python interface.py 8080               -> autre port
    python interface.py --sans-navigateur  -> n'ouvre pas le navigateur

Aucune dependance : bibliotheque standard uniquement. Les scripts sont executes avec
le Python de .venv s'il existe, sinon avec le Python qui lance cette interface.
Le serveur n'ecoute que sur 127.0.0.1 (accessible uniquement depuis cette machine).
"""
import csv
import json
import mimetypes
import os
import signal
import subprocess
import sys
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

ICI = Path(__file__).resolve().parent
DOSSIERS_RESULTATS = ["resultats_sequentiel", "resultats_parallele", "etude_detection",
                      "banc_essai", "visualisation"]
TYPES = {".csv": "csv", ".png": "image", ".jpg": "image", ".svg": "image", ".json": "json",
         ".html": "html", ".log": "texte", ".txt": "texte"}
MAX_LIGNES = 50_000
MAX_LIGNES_CSV = 500
NB_COEURS = os.cpu_count() or 4


def python_du_projet():
    """Le Python de .venv s'il existe (pandas, pyspark...), sinon celui qui lance l'interface."""
    for candidat in (ICI / ".venv" / "Scripts" / "python.exe", ICI / ".venv" / "bin" / "python"):
        if candidat.is_file():
            return str(candidat)
    return sys.executable


PYTHON = python_du_projet()


# ------------------------------------------------------------------
# 1. Commandes autorisees (aucune commande libre n'est acceptee)
# ------------------------------------------------------------------
ACTIONS = {
    "sequentiel": ("Analyse sequentielle (pandas)", "resultats_sequentiel"),
    "parallele": ("Analyse parallele (Spark)", "resultats_parallele"),
    "detection": ("Etude de la detection", "etude_detection"),
    "banc": ("Banc d'essai", "banc_essai"),
    "mesures": ("Analyse des mesures", "banc_essai"),
    "visualisation": ("Visualisation et rapport", "visualisation"),
}


def entier(valeur, mini, maxi, defaut):
    try:
        n = int(valeur)
    except (TypeError, ValueError):
        return defaut
    return max(mini, min(maxi, n))


def liste_entiers(valeur, mini, maxi, nom):
    if isinstance(valeur, str):
        valeur = valeur.replace(",", " ").split()
    sortie = []
    for x in valeur or []:
        try:
            n = int(x)
        except (TypeError, ValueError):
            raise ValueError(f"{nom} : valeur invalide {x!r}")
        if not mini <= n <= maxi:
            raise ValueError(f"{nom} : {n} hors de l'intervalle [{mini}, {maxi}]")
        sortie.append(n)
    if not sortie:
        raise ValueError(f"{nom} : indiquez au moins une valeur")
    return sortie


def construire(action, p):
    if action not in ACTIONS:
        raise ValueError(f"Action inconnue : {action!r}")
    libelle = ACTIONS[action][0]
    if action == "sequentiel":
        args = ["analyse_sequentielle.py"]
    elif action == "parallele":
        c = entier(p.get("coeurs"), 1, 256, 4)
        args = ["analyse_parallele.py", str(c)]
        libelle += f" - {c} coeur(s)"
    elif action == "detection":
        args = ["etude_detection.py"]
    elif action == "banc":
        mode = p.get("mode", "rapide")
        args = ["banc_essai.py"]
        if mode == "rapide":
            args.append("--rapide")
            libelle += " (rapide)"
        elif mode == "perso":
            fac = liste_entiers(p.get("facteurs"), 1, 64, "Facteurs")
            coe = liste_entiers(p.get("coeurs"), 1, 256, "Coeurs")
            rep = entier(p.get("repetitions"), 1, 50, 5)
            args += ["--facteurs", *map(str, fac), "--coeurs", *map(str, coe),
                     "--repetitions", str(rep)]
            libelle += " (personnalise)"
        else:
            libelle += " (complet)"
        if p.get("sans_pandas"):
            args.append("--sans-pandas")
    elif action == "mesures":
        args = ["analyse_resultats.py"]
    else:  # visualisation
        args = ["visualisation.py"]
        if p.get("version") == "parallele":
            args.append("parallele")
            libelle += " (parallele)"
    if not (ICI / args[0]).is_file():
        raise ValueError(f"Script introuvable : {args[0]}")
    return [PYTHON, "-u", *args], libelle


# ------------------------------------------------------------------
# 2. Execution d'une commande a la fois, sortie lue en continu
# ------------------------------------------------------------------
class Tache:
    def __init__(self):
        self.verrou = threading.Lock()
        self.id = None
        self.proc = None
        self.action = None
        self.libelle = ""
        self.lignes = []
        self.debut = self.fin = None
        self.code = None
        self.arretee = False
        self.historique = {}

    def _en_cours(self):
        return self.proc is not None and self.code is None

    def lancer(self, action, params):
        with self.verrou:
            if self._en_cours():
                raise RuntimeError("Une commande est deja en cours. Attendez la fin ou arretez-la.")
            cmd, libelle = construire(action, params or {})
            env = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8")
            options = {}
            if os.name == "nt":
                options["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
            else:
                options["start_new_session"] = True
            proc = subprocess.Popen(cmd, cwd=ICI, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    stdin=subprocess.DEVNULL, env=env, text=True,
                                    encoding="utf-8", errors="replace", bufsize=1, **options)
            self.id = (self.id or 0) + 1
            self.proc, self.action, self.libelle = proc, action, libelle
            self.lignes = ["$ python " + " ".join(cmd[2:]), ""]
            self.debut, self.fin, self.code, self.arretee = time.time(), None, None, False
        threading.Thread(target=self._lire, args=(proc,), daemon=True).start()

    def _lire(self, proc):
        for ligne in proc.stdout:
            with self.verrou:
                if len(self.lignes) < MAX_LIGNES:
                    self.lignes.append(ligne.rstrip("\r\n"))
                elif len(self.lignes) == MAX_LIGNES:
                    self.lignes.append("... (sortie tronquee)")
        code = proc.wait()
        with self.verrou:
            self.code, self.fin = code, time.time()
            self.historique[self.action] = {"code": code, "duree": self.fin - self.debut,
                                            "fin": self.fin, "arretee": self.arretee}

    def arreter(self):
        with self.verrou:
            if not self._en_cours():
                return False
            self.arretee = True
            proc = self.proc
        try:
            if os.name == "nt":   # /T : tue aussi les enfants (la JVM de Spark)
                subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                               capture_output=True)
            else:
                os.killpg(proc.pid, signal.SIGTERM)
        except (OSError, ProcessLookupError):
            pass
        return True

    def etat(self, depuis):
        with self.verrou:
            maintenant = self.fin or time.time()
            return {"id": self.id, "en_cours": self._en_cours(), "action": self.action,
                    "libelle": self.libelle, "lignes": self.lignes[depuis:],
                    "total": len(self.lignes), "code": self.code, "arretee": self.arretee,
                    "duree": (maintenant - self.debut) if self.debut else 0,
                    "historique": self.historique}


tache = Tache()


# ------------------------------------------------------------------
# 3. Lecture des resultats (uniquement dans les dossiers de resultats)
# ------------------------------------------------------------------
def decrire(f, chemin):
    s = f.stat()
    return {"nom": chemin.split("/", 1)[1], "chemin": chemin, "type": TYPES[f.suffix.lower()],
            "taille": s.st_size, "modifie": s.st_mtime}


def lister_resultats():
    dossiers = []
    for nom in DOSSIERS_RESULTATS:
        d = ICI / nom
        if not d.is_dir():
            continue
        fichiers = [decrire(f, f"{nom}/{f.name}") for f in sorted(d.iterdir())
                    if f.is_file() and f.suffix.lower() in TYPES]
        journaux = d / "journaux"
        if journaux.is_dir():
            logs = sorted((f for f in journaux.iterdir() if f.is_file() and f.suffix.lower() in TYPES),
                          key=lambda f: f.stat().st_mtime, reverse=True)[:30]
            fichiers += [decrire(f, f"{nom}/journaux/{f.name}") for f in logs]
        dossiers.append({"dossier": nom, "fichiers": fichiers})
    return dossiers


def chemin_sur(relatif):
    relatif = unquote(relatif).replace("\\", "/").lstrip("/")
    p = (ICI / relatif).resolve()
    for nom in DOSSIERS_RESULTATS:
        base = (ICI / nom).resolve()
        if base in p.parents and p.is_file():
            return p
    return None


def lire_csv(p):
    with open(p, newline="", encoding="utf-8-sig", errors="replace") as f:
        lecteur = csv.reader(f)
        entete = next(lecteur, [])
        lignes, total = [], 0
        for ligne in lecteur:
            total += 1
            if len(lignes) < MAX_LIGNES_CSV:
                lignes.append(ligne)
    return {"colonnes": entete, "lignes": lignes, "total": total}


# ------------------------------------------------------------------
# 4. Serveur HTTP
# ------------------------------------------------------------------
class Gestionnaire(BaseHTTPRequestHandler):
    server_version = "Projet06"

    def log_message(self, *args):
        pass

    def _envoyer(self, corps, type_mime, code=200):
        self.send_response(code)
        self.send_header("Content-Type", type_mime)
        self.send_header("Content-Length", str(len(corps)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(corps)

    def _json(self, obj, code=200):
        self._envoyer(json.dumps(obj, ensure_ascii=False).encode("utf-8"),
                      "application/json; charset=utf-8", code)

    def _hote_local(self):
        hote = (self.headers.get("Host") or "").rsplit(":", 1)[0]
        return hote in ("127.0.0.1", "localhost")

    def do_GET(self):
        if not self._hote_local():
            return self._json({"erreur": "hote refuse"}, 403)
        u = urlparse(self.path)
        q = parse_qs(u.query)
        if u.path in ("/", "/index.html"):
            self._envoyer(PAGE.encode("utf-8"), "text/html; charset=utf-8")
        elif u.path == "/api/info":
            self._json({"coeurs": NB_COEURS, "python": PYTHON, "dossier": str(ICI)})
        elif u.path == "/api/etat":
            self._json(tache.etat(entier(q.get("depuis", ["0"])[0], 0, 10**9, 0)))
        elif u.path == "/api/resultats":
            self._json({"dossiers": lister_resultats()})
        elif u.path == "/api/csv":
            p = chemin_sur(q.get("chemin", [""])[0])
            if not p or p.suffix.lower() != ".csv":
                return self._json({"erreur": "fichier introuvable"}, 404)
            self._json(lire_csv(p))
        elif u.path.startswith("/fichier/"):
            p = chemin_sur(u.path[len("/fichier/"):])
            if not p:
                return self._json({"erreur": "fichier introuvable"}, 404)
            mime = mimetypes.guess_type(p.name)[0] or "application/octet-stream"
            if mime.startswith("text/") or p.suffix.lower() in (".json", ".log", ".csv"):
                mime = ("text/plain" if p.suffix.lower() in (".log", ".csv") else mime) + "; charset=utf-8"
            self._envoyer(p.read_bytes(), mime)
        else:
            self._json({"erreur": "introuvable"}, 404)

    def do_POST(self):
        # En-tete personnalise + hote local : bloque les requetes venant d'autres sites
        if not self._hote_local() or self.headers.get("X-Projet06") != "1":
            return self._json({"erreur": "requete refusee"}, 403)
        try:
            n = min(int(self.headers.get("Content-Length") or 0), 10_000)
            corps = json.loads(self.rfile.read(n) or b"{}")
        except (ValueError, json.JSONDecodeError):
            return self._json({"erreur": "JSON invalide"}, 400)
        u = urlparse(self.path)
        if u.path == "/api/lancer":
            try:
                tache.lancer(corps.get("action"), corps.get("params") or {})
            except RuntimeError as e:
                return self._json({"erreur": str(e)}, 409)
            except (ValueError, OSError) as e:
                return self._json({"erreur": str(e)}, 400)
            self._json({"ok": True})
        elif u.path == "/api/arreter":
            self._json({"ok": tache.arreter()})
        else:
            self._json({"erreur": "introuvable"}, 404)


# ------------------------------------------------------------------
# 5. Page web
# ------------------------------------------------------------------
PAGE = r"""<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Projet 06 - Analyse parallèle du trafic réseau</title>
<style>
:root{--bg:#f4f5f7;--carte:#fff;--bord:#e1e4e9;--texte:#1c2230;--doux:#677085;--accent:#2f5fd0;
--accent-doux:#e9effc;--ok:#1d8048;--ko:#c0392b;--encours:#a86b12;--console:#10151d;--console-texte:#d5dce7}
*{box-sizing:border-box}
body{margin:0;font:14px/1.45 "Segoe UI",system-ui,-apple-system,Roboto,sans-serif;background:var(--bg);color:var(--texte)}
header{display:flex;align-items:center;gap:18px;padding:14px 24px;background:var(--carte);border-bottom:1px solid var(--bord);position:sticky;top:0;z-index:5;flex-wrap:wrap}
header h1{font-size:17px;margin:0;font-weight:650}
.sous{color:var(--doux);font-size:12.5px}
.pastille{margin-left:auto;padding:5px 13px;border-radius:999px;font-size:12.5px;font-weight:600;background:#eceff3;color:var(--doux);white-space:nowrap}
.pastille.encours{background:#fcf1de;color:var(--encours)}
.pastille.ok{background:#e3f4ea;color:var(--ok)}
.pastille.ko{background:#fbe8e5;color:var(--ko)}
main{display:grid;grid-template-columns:370px minmax(0,1fr);gap:20px;padding:20px 24px;max-width:1680px;margin:0 auto}
@media(max-width:1050px){main{grid-template-columns:1fr}}
.etapes{display:flex;flex-direction:column;gap:12px}
.etape{background:var(--carte);border:1px solid var(--bord);border-radius:10px;padding:14px 16px}
.etape .titre{display:flex;align-items:center;gap:10px;font-weight:650}
.num{width:24px;height:24px;border-radius:50%;background:var(--accent-doux);color:var(--accent);display:grid;place-items:center;font-size:12.5px;flex:none}
.etape p{margin:6px 0 10px;color:var(--doux);font-size:12.8px}
.ligne{display:flex;gap:10px;align-items:flex-end;flex-wrap:wrap}
.champ{display:flex;flex-direction:column;gap:3px;font-size:12px;color:var(--doux)}
.case{display:flex;gap:6px;align-items:center;font-size:12.5px;color:var(--doux)}
input[type=number],input[type=text],select{font:inherit;font-size:13px;padding:5px 8px;border:1px solid var(--bord);border-radius:6px;background:#fff;color:var(--texte)}
input[type=number]{width:72px}
input[type=text]{width:96px}
button{font:inherit;font-weight:600;border:0;border-radius:7px;padding:7px 15px;cursor:pointer;background:var(--accent);color:#fff}
button:hover:not(:disabled){filter:brightness(1.08)}
button:disabled{opacity:.42;cursor:not-allowed}
button.secondaire{background:#eceff3;color:var(--texte);padding:5px 11px;font-size:12.5px}
button.danger{background:var(--ko);padding:5px 11px;font-size:12.5px}
.dernier{font-size:12px;color:var(--doux);margin-left:auto;align-self:center}
.dernier.ok{color:var(--ok)} .dernier.ko{color:var(--ko)}
a{color:var(--accent)}
.lien{font-size:12.5px;align-self:center}
.droite{display:flex;flex-direction:column;gap:20px;min-width:0}
.panneau{background:var(--carte);border:1px solid var(--bord);border-radius:10px;overflow:hidden}
.tete{display:flex;align-items:center;gap:10px;padding:10px 14px;border-bottom:1px solid var(--bord);flex-wrap:wrap}
.tete h2{font-size:14.5px;margin:0}
.tete .info{color:var(--doux);font-size:12.5px}
.tete .outils{margin-left:auto;display:flex;gap:8px;align-items:center}
#console{background:var(--console);color:var(--console-texte);font:12.5px/1.5 Consolas,"Cascadia Mono","Courier New",monospace;padding:12px 14px;height:400px;overflow:auto;white-space:pre;margin:0;resize:vertical}
#console:empty::before{content:"Cliquez sur « Lancer » pour exécuter une étape. Sa sortie s'affichera ici en direct.";color:#7d8797}
#console .cmd{color:#8b96a8} #console .h{color:#93b6ff;font-weight:700} #console .err{color:#ff8f85}
#message{display:none;margin:0;padding:8px 14px;background:#fbe8e5;color:var(--ko);font-size:13px;border-bottom:1px solid var(--bord)}
.onglets{display:flex;gap:4px;padding:8px 10px 0;border-bottom:1px solid var(--bord);flex-wrap:wrap}
.onglet{background:none;color:var(--doux);border-radius:7px 7px 0 0;padding:7px 13px}
.onglet.actif{background:var(--accent-doux);color:var(--accent)}
.onglet small{font-weight:500;opacity:.75}
.resultats{display:grid;grid-template-columns:250px minmax(0,1fr);min-height:440px}
@media(max-width:700px){.resultats{grid-template-columns:1fr}}
.fichiers{border-right:1px solid var(--bord);padding:8px;overflow:auto;max-height:680px}
.fichier{display:flex;gap:8px;align-items:center;width:100%;text-align:left;background:none;color:var(--texte);font-weight:500;padding:6px 8px;border-radius:6px;font-size:13px;word-break:break-all}
.fichier:hover{background:#f1f3f6}
.fichier.actif{background:var(--accent-doux);color:var(--accent)}
.type{font-size:10px;font-weight:700;padding:1px 5px;border-radius:4px;background:#eceff3;color:var(--doux);text-transform:uppercase;flex:none}
.vue{padding:14px;overflow:auto;max-height:680px;min-width:0}
.vue h3{font-size:14px;margin:0 0 4px}
.vue .meta{color:var(--doux);font-size:12.5px;margin-bottom:10px}
table{border-collapse:collapse;font-size:12.5px}
th,td{border-bottom:1px solid var(--bord);padding:5px 10px;text-align:left;white-space:nowrap}
th{position:sticky;top:-14px;background:#f6f7f9;font-weight:600}
td.n{text-align:right;font-variant-numeric:tabular-nums}
tr:hover td{background:#fafbfc}
.vue img{max-width:100%;border:1px solid var(--bord);border-radius:6px;background:#fff}
.vue iframe{width:100%;height:620px;border:1px solid var(--bord);border-radius:6px}
.vue pre{background:#f6f7f9;border:1px solid var(--bord);border-radius:6px;padding:10px;font:12.5px/1.5 Consolas,monospace;overflow:auto;margin:0}
.vide{color:var(--doux);padding:40px 20px;text-align:center}
</style>
</head>
<body>
<header>
  <div>
    <h1>Projet 06 — Analyse parallèle du trafic réseau</h1>
    <div class="sous" id="infos">CIC-IDS2017 · pandas contre Spark</div>
  </div>
  <span class="pastille" id="pastille">Prêt</span>
</header>

<main>
  <section class="etapes">
    <div class="etape">
      <div class="titre"><span class="num">1</span>Analyse séquentielle</div>
      <p>Version de référence avec pandas, sur 1 cœur.</p>
      <div class="ligne"><button data-action="sequentiel">Lancer</button><span class="dernier" data-dernier="sequentiel"></span></div>
    </div>

    <div class="etape">
      <div class="titre"><span class="num">2</span>Analyse parallèle</div>
      <p>Même analyse avec Spark en mode local sur plusieurs cœurs.</p>
      <div class="ligne">
        <label class="champ">Cœurs<input type="number" id="p-coeurs" min="1" value="4"></label>
        <button data-action="parallele">Lancer</button><span class="dernier" data-dernier="parallele"></span>
      </div>
    </div>

    <div class="etape">
      <div class="titre"><span class="num">3</span>Étude de la détection</div>
      <p>Précision, rappel et F1 selon le seuil et la fenêtre.</p>
      <div class="ligne"><button data-action="detection">Lancer</button><span class="dernier" data-dernier="detection"></span></div>
    </div>

    <div class="etape">
      <div class="titre"><span class="num">4</span>Banc d'essai</div>
      <p>Mesure pandas et Spark sur plusieurs tailles de données et nombres de cœurs.</p>
      <div class="ligne">
        <label class="champ">Mode
          <select id="b-mode">
            <option value="rapide">Rapide (x1, x2 · 1–2 cœurs · 2 rép.)</option>
            <option value="complet">Complet (x1–x8 · 1–8 cœurs · 5 rép.)</option>
            <option value="perso">Personnalisé</option>
          </select>
        </label>
      </div>
      <div class="ligne" id="b-perso" style="display:none;margin-top:8px">
        <label class="champ">Facteurs<input type="text" id="b-facteurs" value="1 2 4 8"></label>
        <label class="champ">Cœurs<input type="text" id="b-coeurs" value="1 2 4 8"></label>
        <label class="champ">Répétitions<input type="number" id="b-rep" min="1" max="50" value="5"></label>
      </div>
      <div class="ligne" style="margin-top:8px">
        <label class="case"><input type="checkbox" id="b-sans"> Spark uniquement</label>
      </div>
      <div class="ligne" style="margin-top:10px"><button data-action="banc">Lancer</button><span class="dernier" data-dernier="banc"></span></div>
    </div>

    <div class="etape">
      <div class="titre"><span class="num">5</span>Analyse des mesures</div>
      <p>Speedup, efficacité, loi d'Amdahl et graphiques du banc d'essai.</p>
      <div class="ligne"><button data-action="mesures">Lancer</button><span class="dernier" data-dernier="mesures"></span></div>
    </div>

    <div class="etape">
      <div class="titre"><span class="num">6</span>Visualisation et rapport</div>
      <p>Graphiques et rapport HTML complet.</p>
      <div class="ligne">
        <label class="champ">Résultats
          <select id="v-version"><option value="sequentiel">Séquentiels</option><option value="parallele">Parallèles</option></select>
        </label>
        <button data-action="visualisation">Lancer</button>
        <a class="lien" href="/fichier/visualisation/rapport.html" target="_blank">Ouvrir le rapport ↗</a>
        <span class="dernier" data-dernier="visualisation"></span>
      </div>
    </div>
  </section>

  <section class="droite">
    <div class="panneau">
      <div class="tete">
        <h2>Console</h2><span class="info" id="tache-info"></span>
        <div class="outils">
          <button class="secondaire" id="copier">Copier</button>
          <button class="secondaire" id="effacer">Effacer</button>
          <button class="danger" id="arreter" disabled>Arrêter</button>
        </div>
      </div>
      <p id="message"></p>
      <pre id="console"></pre>
    </div>

    <div class="panneau">
      <div class="tete"><h2>Résultats</h2><span class="info" id="res-info"></span>
        <div class="outils"><button class="secondaire" id="rafraichir">Rafraîchir</button></div>
      </div>
      <div class="onglets" id="onglets"></div>
      <div class="resultats">
        <div class="fichiers" id="fichiers"></div>
        <div class="vue" id="vue"><div class="vide">Choisissez un fichier à afficher.</div></div>
      </div>
    </div>
  </section>
</main>

<script>
const $ = s => document.querySelector(s);
const NOMS = {resultats_sequentiel:"Séquentiel", resultats_parallele:"Parallèle", etude_detection:"Détection",
              banc_essai:"Banc d'essai", visualisation:"Rapport"};
const DOSSIER = {sequentiel:"resultats_sequentiel", parallele:"resultats_parallele", detection:"etude_detection",
                 banc:"banc_essai", mesures:"banc_essai", visualisation:"visualisation"};
const DEFAUT = {sequentiel:"labels.csv", parallele:"labels.csv", detection:"scans_seuils.png",
                banc:"mesures_brutes.csv", mesures:"2_speedup.png", visualisation:"rapport.html"};

let tacheId, offset = 0, enCours = false, occupe = false;
let dossiers = [], ongletActif = null, fichierActif = null;

async function api(url, corps) {
  const opt = corps === undefined ? {} :
    {method: "POST", headers: {"Content-Type": "application/json", "X-Projet06": "1"}, body: JSON.stringify(corps)};
  const r = await fetch(url, opt);
  const d = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(d.erreur || r.statusText);
  return d;
}
const duree = s => s < 60 ? `${s.toFixed(1)} s` : `${Math.floor(s / 60)} min ${String(Math.round(s % 60)).padStart(2, "0")} s`;
const taille = o => o < 1024 ? `${o} o` : o < 1048576 ? `${(o / 1024).toFixed(1)} Ko` : `${(o / 1048576).toFixed(1)} Mo`;
function message(txt) { const m = $("#message"); m.textContent = txt || ""; m.style.display = txt ? "block" : "none"; }

function params(action) {
  if (action === "parallele") return {coeurs: $("#p-coeurs").value};
  if (action === "banc") return {mode: $("#b-mode").value, facteurs: $("#b-facteurs").value,
    coeurs: $("#b-coeurs").value, repetitions: $("#b-rep").value, sans_pandas: $("#b-sans").checked};
  if (action === "visualisation") return {version: $("#v-version").value};
  return {};
}

document.querySelectorAll("[data-action]").forEach(b => b.addEventListener("click", async () => {
  message("");
  try {
    await api("/api/lancer", {action: b.dataset.action, params: params(b.dataset.action)});
    actualiser();
  } catch (e) { message(e.message); }
}));
$("#b-mode").addEventListener("change", e => $("#b-perso").style.display = e.target.value === "perso" ? "flex" : "none");
$("#arreter").addEventListener("click", () => api("/api/arreter", {}).catch(e => message(e.message)));
$("#effacer").addEventListener("click", () => $("#console").textContent = "");
$("#copier").addEventListener("click", () => navigator.clipboard.writeText($("#console").textContent));
$("#rafraichir").addEventListener("click", () => chargerResultats(true));

function ajouterLignes(lignes) {
  if (!lignes.length) return;
  const c = $("#console");
  const enBas = c.scrollHeight - c.scrollTop - c.clientHeight < 40;
  const frag = document.createDocumentFragment();
  for (const l of lignes) {
    const s = document.createElement("span");
    s.textContent = l + "\n";
    if (l.startsWith("$ ")) s.className = "cmd";
    else if (/^\s*===/.test(l)) s.className = "h";
    else if (/traceback|error|erreur|exception|different !|échec|echec/i.test(l)) s.className = "err";
    frag.appendChild(s);
  }
  c.appendChild(frag);
  if (enBas) c.scrollTop = c.scrollHeight;
}

function pastille(classe, texte) { const p = $("#pastille"); p.className = "pastille " + classe; p.textContent = texte; }

async function actualiser() {
  if (occupe) return;
  occupe = true;
  try {
    let d = await api(`/api/etat?depuis=${offset}`);
    if (d.id !== tacheId) {
      tacheId = d.id; offset = 0; $("#console").textContent = "";
      d = await api("/api/etat?depuis=0");
    }
    ajouterLignes(d.lignes);
    offset = d.total;
    const etaitEnCours = enCours;
    enCours = d.en_cours;
    document.querySelectorAll("[data-action]").forEach(b => b.disabled = enCours);
    $("#arreter").disabled = !enCours;
    if (d.id === null) { pastille("", "Prêt"); $("#tache-info").textContent = ""; }
    else {
      $("#tache-info").textContent = `${d.libelle} · ${duree(d.duree)}`;
      if (enCours) pastille("encours", `En cours : ${d.libelle}`);
      else if (d.arretee) pastille("ko", "Arrêté");
      else if (d.code === 0) pastille("ok", `Terminé en ${duree(d.duree)}`);
      else pastille("ko", `Erreur (code ${d.code})`);
    }
    document.querySelectorAll("[data-dernier]").forEach(s => {
      const h = d.historique[s.dataset.dernier];
      if (enCours && d.action === s.dataset.dernier) { s.className = "dernier"; s.textContent = "en cours…"; return; }
      if (!h) { s.textContent = ""; return; }
      s.className = "dernier " + (h.code === 0 ? "ok" : "ko");
      s.textContent = h.arretee ? "arrêté" : h.code === 0 ? `✓ ${duree(h.duree)}` : `✗ code ${h.code}`;
    });
    if (etaitEnCours && !enCours) {
      await chargerResultats();
      const dos = DOSSIER[d.action];
      if (dossiers.some(x => x.dossier === dos)) { ongletActif = dos; dessinerOnglets(); ouvrirDefaut(d.action); }
    }
  } catch (e) {
    pastille("ko", "Serveur injoignable");
  } finally { occupe = false; }
}

async function chargerResultats(garderVue) {
  try { dossiers = (await api("/api/resultats")).dossiers; } catch (e) { return; }
  if (!dossiers.some(x => x.dossier === ongletActif)) ongletActif = dossiers.length ? dossiers[0].dossier : null;
  dessinerOnglets();
  if (garderVue && fichierActif) {
    const f = fichiersActifs().find(x => x.chemin === fichierActif);
    if (f) ouvrirFichier(f);
  }
}
const fichiersActifs = () => (dossiers.find(x => x.dossier === ongletActif) || {fichiers: []}).fichiers;

function dessinerOnglets() {
  const o = $("#onglets"); o.replaceChildren();
  for (const d of dossiers) {
    const b = document.createElement("button");
    b.className = "onglet" + (d.dossier === ongletActif ? " actif" : "");
    b.innerHTML = `${NOMS[d.dossier] || d.dossier} <small>${d.fichiers.length}</small>`;
    b.onclick = () => { ongletActif = d.dossier; dessinerOnglets(); };
    o.appendChild(b);
  }
  $("#res-info").textContent = dossiers.length ? "" : "Aucun résultat pour l'instant : lancez une étape.";
  const l = $("#fichiers"); l.replaceChildren();
  for (const f of fichiersActifs()) {
    const b = document.createElement("button");
    b.className = "fichier" + (f.chemin === fichierActif ? " actif" : "");
    b.innerHTML = `<span class="type">${f.type}</span><span></span>`;
    b.lastChild.textContent = f.nom;
    b.title = `${taille(f.taille)} · ${new Date(f.modifie * 1000).toLocaleString("fr-FR")}`;
    b.onclick = () => ouvrirFichier(f);
    l.appendChild(b);
  }
}

function ouvrirDefaut(action) {
  const fs = fichiersActifs();
  const f = fs.find(x => x.nom === DEFAUT[action]) || fs[0];
  if (f) ouvrirFichier(f);
}

function enTete(f) {
  const t = document.createElement("div");
  t.innerHTML = `<h3></h3><div class="meta"></div>`;
  t.querySelector("h3").textContent = f.nom;
  t.querySelector(".meta").textContent = `${NOMS[f.chemin.split("/")[0]]} · ${taille(f.taille)} · modifié le ${new Date(f.modifie * 1000).toLocaleString("fr-FR")}`;
  return t;
}

async function ouvrirFichier(f) {
  fichierActif = f.chemin; dessinerOnglets();
  const vue = $("#vue");
  vue.innerHTML = `<div class="vide">Chargement…</div>`;
  const url = "/fichier/" + f.chemin.split("/").map(encodeURIComponent).join("/") + "?t=" + Date.now();
  const tete = enTete(f);
  try {
    if (f.type === "csv") {
      const d = await api("/api/csv?chemin=" + encodeURIComponent(f.chemin));
      tete.querySelector(".meta").textContent += ` · ${d.total} ligne(s)` + (d.total > d.lignes.length ? `, ${d.lignes.length} premières affichées` : "");
      vue.replaceChildren(tete, tableau(d));
    } else if (f.type === "image") {
      const img = document.createElement("img"); img.src = url; img.alt = f.nom;
      vue.replaceChildren(tete, img);
    } else if (f.type === "html") {
      const a = document.createElement("a"); a.href = url; a.target = "_blank"; a.textContent = "Ouvrir dans un nouvel onglet ↗";
      tete.querySelector(".meta").append(" · ", a);
      const fr = document.createElement("iframe"); fr.src = url;
      vue.replaceChildren(tete, fr);
    } else {
      let txt = await (await fetch(url)).text();
      if (f.type === "json") { try { txt = JSON.stringify(JSON.parse(txt), null, 2); } catch (e) {} }
      const pre = document.createElement("pre"); pre.textContent = txt;
      vue.replaceChildren(tete, pre);
    }
  } catch (e) { vue.innerHTML = ""; const v = document.createElement("div"); v.className = "vide"; v.textContent = e.message; vue.appendChild(v); }
}

function tableau(d) {
  const t = document.createElement("table");
  const tr = document.createElement("tr");
  for (const c of d.colonnes) { const th = document.createElement("th"); th.textContent = c; tr.appendChild(th); }
  const thead = document.createElement("thead"); thead.appendChild(tr); t.appendChild(thead);
  const tb = document.createElement("tbody");
  for (const l of d.lignes) {
    const r = document.createElement("tr");
    for (const v of l) {
      const td = document.createElement("td");
      td.textContent = v;
      if (/^-?\d[\d.,]*(e[+-]?\d+)?$/i.test(v.trim())) td.className = "n";
      r.appendChild(td);
    }
    tb.appendChild(r);
  }
  t.appendChild(tb);
  return t;
}

api("/api/info").then(i => {
  $("#p-coeurs").max = i.coeurs;
  $("#infos").textContent = `CIC-IDS2017 · pandas contre Spark · ${i.coeurs} cœurs logiques`;
  $("#infos").title = `Python : ${i.python}`;
}).catch(() => {});
chargerResultats();
actualiser();
setInterval(actualiser, 800);
</script>
</body>
</html>
"""


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    port = int(args[0]) if args else 8000
    serveur = ThreadingHTTPServer(("127.0.0.1", port), Gestionnaire)
    url = f"http://127.0.0.1:{port}/"
    print(f"Interface disponible sur {url}   (Ctrl+C pour arreter)")
    print(f"Python utilise pour les scripts : {PYTHON}")
    if "--sans-navigateur" not in sys.argv:
        threading.Timer(1.0, lambda: webbrowser.open(url)).start()
    try:
        serveur.serve_forever()
    except KeyboardInterrupt:
        print("\nArret de l'interface.")
    finally:
        tache.arreter()
        serveur.server_close()


if __name__ == "__main__":
    main()
