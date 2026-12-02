"""Tableau de bord de démonstration de la partie 3 (3.1 à 3.4).

Une seule page : http://localhost:8099
  - boutons pour lancer / arrêter chaque scénario Docker ;
  - la table des philosophes et des fourchettes en direct ;
  - l'annuaire Eureka (TP4) ;
  - le nombre de fois où une fourchette a servi à deux philosophes en même temps ;
  - un tableau qui compare les scénarios lancés pendant la session.

Usage (dans le dossier du projet) :  python demo\\serveur_demo.py
Prérequis : Docker Desktop démarré. Aucun paquet Python à installer.
"""
import json
import os
import subprocess
import sys
import threading
import time
import urllib.request
import webbrowser
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(REPO, "scripts"))
sys.dont_write_bytecode = True
from analyse_traces import analyse  # noqa: E402

DOCKER_BIN = r"C:\Program Files\Docker\Docker\resources\bin"
if os.path.isdir(DOCKER_BIN):
    os.environ["PATH"] = DOCKER_BIN + os.pathsep + os.environ["PATH"]

PORT = 8099
SCENARIOS = {
    "3.1": {
        "title": "3.1 Table simple (sans verrou)",
        "file": "docker-compose.part3-supervisor.yml",
        "env": {"SUPERVISOR_LOCKING": "false", "SUPERVISOR_RACE_WINDOW_MS": "50"},
        "hint": "Le superviseur vérifie puis réserve sans verrou : deux demandes simultanées peuvent "
                "obtenir la même fourchette. Le compteur de conflits doit monter.",
    },
    "3.2": {
        "title": "3.2 Avec verrou",
        "file": "docker-compose.part3-supervisor.yml",
        "env": {"SUPERVISOR_LOCKING": "true", "SUPERVISOR_RACE_WINDOW_MS": "50"},
        "hint": "Même scénario, mais « vérifier puis réserver » est protégé par un verrou : "
                "le compteur de conflits reste à 0.",
    },
    "3.3": {
        "title": "3.3 Jetons (sans superviseur)",
        "file": "docker-compose.part3-token.yml",
        "env": {},
        "hint": "Aucun superviseur : chaque fourchette a un jeton unique que les philosophes "
                "s'échangent en HTTP. Aucun conflit possible.",
    },
    "3.4": {
        "title": "3.4 ZooKeeper",
        "file": "docker-compose.part3-zookeeper.yml",
        "env": {},
        "hint": "Un verrou distribué ZooKeeper par fourchette, pris dans l'ordre croissant.",
    },
}
FILES = sorted({s["file"] for s in SCENARIOS.values()})

state = {"scenario": None, "phase": "arrêté", "since": time.time(), "busy": False, "message": ""}
live = {}
results = {}
guard = threading.Lock()


def get(url, headers=None, timeout=1.5):
    try:
        request = urllib.request.Request(url, headers=headers or {})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.load(response)
    except Exception:
        return None


def compose(file, env, *args, timeout=300):
    return subprocess.run(["docker", "compose", "-f", file, *args], cwd=REPO,
                          env={**os.environ, **env}, capture_output=True, text=True,
                          errors="replace", timeout=timeout)


def stop_all():
    for file in FILES:
        compose(file, {}, "down", timeout=180)


def set_state(**values):
    with guard:
        state.update(values)
        state["since"] = time.time()


def start(key):
    scenario = SCENARIOS[key]
    try:
        set_state(scenario=key, phase="démarrage", busy=True, message="Arrêt du scénario précédent…")
        live.clear()
        stop_all()
        results.pop(key, None)
        set_state(message="Lancement des conteneurs…")
        # Le nombre de repas n'est pas imposé : PHILOSOPHER_CYCLES (PowerShell) ou le défaut de Compose (10)
        env = dict(scenario["env"])
        up = compose(scenario["file"], env, "up", "-d")
        if up.returncode:
            set_state(phase="erreur", busy=False,
                      message="Docker n'a pas pu démarrer : " + (up.stderr or "")[-300:])
            return
        set_state(busy=False, message="")
    except Exception as exception:  # noqa: BLE001
        set_state(phase="erreur", busy=False, message=f"Erreur : {exception}")


def stop():
    try:
        set_state(phase="arrêt", busy=True, message="Arrêt des conteneurs…")
        stop_all()
        live.clear()
        set_state(scenario=None, phase="arrêté", busy=False, message="")
    except Exception as exception:  # noqa: BLE001
        set_state(phase="erreur", busy=False, message=f"Erreur : {exception}")


def eureka_services():
    data = get("http://localhost:8761/eureka/apps", {"Accept": "application/json"})
    if not data:
        return None
    apps = data.get("applications", {}).get("application", [])
    if isinstance(apps, dict):
        apps = [apps]
    services = []
    for app in apps:
        instances = app.get("instance", [])
        if isinstance(instances, dict):
            instances = [instances]
        services.append({"name": app["name"], "count": len(instances),
                         "status": instances[0].get("status") if instances else "?"})
    return sorted(services, key=lambda a: a["name"])


def holders(events):
    owner = {}
    for e in sorted(events, key=lambda e: (e["timestamp"], e["logicalClock"])):
        fork, action = e.get("fork"), e.get("action")
        if action == "FORK_ACQUIRED" and fork:
            owner[fork] = e["philosopher"]
        elif action == "FORK_RELEASED" and fork and owner.get(fork) == e["philosopher"]:
            del owner[fork]
    return owner


def poll_once(counter):
    key = state["scenario"]
    if key is None or state["phase"] not in ("démarrage", "en marche"):
        return
    with ThreadPoolExecutor(max_workers=8) as pool:
        statuses_f = [pool.submit(get, f"http://localhost:{p}/philosopher/status") for p in range(8091, 8096)]
        supervisor_f = pool.submit(get, "http://localhost:8096/supervisor/pairs")
        eureka_f = pool.submit(eureka_services)
        events_f = pool.submit(get, "http://localhost:8090/monitor/events", None, 5) if counter % 2 == 0 else None
        statuses = [f.result() for f in statuses_f]
        supervisor, eureka = supervisor_f.result(), eureka_f.result()
        events = events_f.result() if events_f else None
    philosophers = []
    for index, status in enumerate(statuses, start=1):
        if status is None:
            philosophers.append({"id": index, "up": False})
            continue
        protocol = status.get("protocol") or {}
        held = protocol.get("heldTokens")
        philosophers.append({
            "id": index, "up": True, "state": protocol.get("state") or status.get("state"),
            "meals": status.get("meals", 0),
            "tokens": sorted(int(k) for k in held) if isinstance(held, dict) else None})
    live.update(philosophers=philosophers, supervisor=supervisor, eureka=eureka)
    if events is not None:
        live["event_count"] = len(events)
        live["events"] = sorted(events, key=lambda e: (e["timestamp"], e["logicalClock"]))[-14:]
        live["owners"] = holders(events)
        if events:
            report = analyse(events)
            live["analysis"] = {"overlaps": report["overlaps"], "meals": sum(report["meals"].values()),
                                "wait_mean_s": report["wait_mean_s"], "wait_max_s": report["wait_max_s"],
                                "token_transfers": report["token_transfers"]}
            results[key] = {"title": SCENARIOS[key]["title"], **live["analysis"],
                            "violations": (supervisor or {}).get("violations")}
    if state["phase"] == "démarrage" and live.get("event_count", 0) > 0:
        set_state(phase="en marche")


def poller():
    counter = 0
    while True:
        try:
            poll_once(counter)
        except Exception:  # noqa: BLE001
            pass
        counter += 1
        time.sleep(1)


def api():
    with guard:
        current = dict(state)
    key = current["scenario"]
    return {
        "scenarios": {k: {"title": v["title"], "hint": v["hint"]} for k, v in SCENARIOS.items()},
        "scenario": key, "phase": current["phase"], "busy": current["busy"], "message": current["message"],
        "elapsed": int(time.time() - current["since"]),
        "live": dict(live), "results": dict(results),
    }


class Handler(BaseHTTPRequestHandler):
    def _send(self, body, kind, code=200):
        self.send_response(code)
        self.send_header("Content-Type", kind)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.startswith("/api"):
            self._send(json.dumps(api()).encode(), "application/json")
        else:
            with open(os.path.join(HERE, "index.html"), "rb") as file:
                self._send(file.read(), "text/html; charset=utf-8")

    def do_POST(self):
        if state["busy"]:
            self._send(b'{"ok":false,"reason":"occupe"}', "application/json", 409)
            return
        if self.path.startswith("/start/") and self.path[7:] in SCENARIOS:
            state["busy"] = True
            threading.Thread(target=start, args=(self.path[7:],), daemon=True).start()
        elif self.path == "/stop":
            state["busy"] = True
            threading.Thread(target=stop, daemon=True).start()
        else:
            self._send(b'{"ok":false}', "application/json", 404)
            return
        self._send(b'{"ok":true}', "application/json")

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    threading.Thread(target=poller, daemon=True).start()
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    print(f"Démonstration : http://localhost:{PORT}  (Ctrl+C pour quitter)")
    print("Les conteneurs lancés restent actifs : utilise le bouton « Arrêter » avant de quitter.")
    if not os.environ.get("DEMO_NO_BROWSER"):
        threading.Timer(1.0, lambda: webbrowser.open(f"http://localhost:{PORT}")).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
