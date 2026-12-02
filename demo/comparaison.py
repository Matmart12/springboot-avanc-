"""Comparaison côte à côte : 3.1 (sans verrou) et 3.2 (avec verrou) sur la même page.

Usage (dans le dossier du projet) :  python demo\\comparaison.py
Prérequis : Docker Desktop démarré. La page s'ouvre sur http://localhost:8099

Deux dîners complets sont lancés en même temps (16 conteneurs, mémoire limitée) :
  - sans verrou : ports 8090 à 8096 et 8761 ;
  - avec verrou : ports 9090 à 9096 et 9761.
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
BASE = "docker-compose.part3-supervisor.yml"
MEMOIRE = os.path.join("demo", "compose-memoire.yml")
DECALAGE = os.path.join("demo", "compose-decalage.yml")
OLD_FILES = ["docker-compose.part3-supervisor.yml", "docker-compose.part3-token.yml",
             "docker-compose.part3-zookeeper.yml", "docker-compose.philosophes.yml",
             "docker-compose.part1.yml"]
STACKS = {
    "sans": {"title": "3.1 Sans verrou", "project": "philo-sans", "locking": "false", "offset": 0,
             "files": [BASE, MEMOIRE]},
    "avec": {"title": "3.2 Avec verrou", "project": "philo-avec", "locking": "true", "offset": 1000,
             "files": [BASE, MEMOIRE, DECALAGE]},
}

state = {"phase": "arrêté", "busy": False, "message": "", "since": time.time()}
live = {key: {} for key in STACKS}
guard = threading.Lock()


def set_state(**values):
    with guard:
        state.update(values)
        state["since"] = time.time()


def get(url, headers=None, timeout=1.5):
    try:
        request = urllib.request.Request(url, headers=headers or {})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.load(response)
    except Exception:  # noqa: BLE001
        return None


def compose(stack, *args, timeout=300):
    command = ["docker", "compose", "-p", stack["project"]]
    for file in stack["files"]:
        command += ["-f", file]
    # Le nombre de repas n'est PAS imposé : il vient de PHILOSOPHER_CYCLES s'il est défini dans
    # PowerShell, sinon boucle infinie (0) : les philosophes mangent jusqu'au bouton « Arrêter ».
    env = {**os.environ, "SUPERVISOR_LOCKING": stack["locking"], "SUPERVISOR_RACE_WINDOW_MS": "50"}
    env.setdefault("PHILOSOPHER_CYCLES", "0")  # 0 = boucle infinie (les conflits sans verrou finissent par apparaitre)
    return subprocess.run(command + list(args), cwd=REPO, env=env, capture_output=True,
                          text=True, errors="replace", timeout=timeout)


def stop_everything():
    for stack in STACKS.values():
        compose(stack, "down", timeout=180)
    for file in OLD_FILES:  # ancien scénario éventuel qui occuperait les ports
        subprocess.run(["docker", "compose", "-f", file, "down"], cwd=REPO, capture_output=True,
                       text=True, errors="replace", timeout=180)


def start():
    try:
        # « préparation » : la page n'observe rien tant que l'ancien dîner n'est pas arrêté
        set_state(phase="préparation", busy=True, message="Arrêt de ce qui tourne déjà…")
        for key in live:
            live[key] = {}
        stop_everything()
        for key in live:
            live[key] = {}
        set_state(phase="démarrage", message="Lancement des deux dîners (16 conteneurs)…")
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda s: compose(s, "up", "-d"), STACKS.values()))
        for outcome in outcomes:
            if outcome.returncode:
                set_state(phase="erreur", busy=False,
                          message="Docker n'a pas pu démarrer : " + (outcome.stderr or "")[-300:])
                return
        set_state(busy=False, message="")
    except Exception as exception:  # noqa: BLE001
        set_state(phase="erreur", busy=False, message=f"Erreur : {exception}")


def stop():
    try:
        set_state(phase="arrêt", busy=True, message="Arrêt des conteneurs…")
        stop_everything()
        for key in live:
            live[key] = {}
        set_state(phase="arrêté", busy=False, message="")
    except Exception as exception:  # noqa: BLE001
        set_state(phase="erreur", busy=False, message=f"Erreur : {exception}")


def eureka_services(offset):
    data = get(f"http://localhost:{8761 + offset}/eureka/apps", {"Accept": "application/json"})
    if not data:
        return None
    apps = data.get("applications", {}).get("application", [])
    if isinstance(apps, dict):
        apps = [apps]
    return sorted(({"name": app["name"]} for app in apps), key=lambda a: a["name"])


def holders(events):
    owner = {}
    for e in sorted(events, key=lambda e: (e["timestamp"], e["logicalClock"])):
        fork, action = e.get("fork"), e.get("action")
        if action == "FORK_ACQUIRED" and fork:
            owner[fork] = e["philosopher"]
        elif action == "FORK_RELEASED" and fork and owner.get(fork) == e["philosopher"]:
            del owner[fork]
    return owner


def container_count(project):
    try:
        out = subprocess.run(["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}"],
                             capture_output=True, text=True, timeout=10).stdout
        return len(out.split())
    except Exception:  # noqa: BLE001
        return 0


def poll_stack(key, counter):
    offset = STACKS[key]["offset"]
    with ThreadPoolExecutor(max_workers=8) as pool:
        statuses_f = [pool.submit(get, f"http://localhost:{p + offset}/philosopher/status")
                      for p in range(8091, 8096)]
        supervisor_f = pool.submit(get, f"http://localhost:{8096 + offset}/supervisor/pairs")
        eureka_f = pool.submit(eureka_services, offset)
        events_f = (pool.submit(get, f"http://localhost:{8090 + offset}/monitor/events", None, 5)
                    if counter % 2 == 0 else None)
        statuses = [f.result() for f in statuses_f]
        supervisor, eureka = supervisor_f.result(), eureka_f.result()
        events = events_f.result() if events_f else None
    target = live[key]
    target["philosophers"] = [
        {"id": i, "up": s is not None, "state": (s or {}).get("state"), "meals": (s or {}).get("meals", 0)}
        for i, s in enumerate(statuses, start=1)]
    target["supervisor"], target["eureka"] = supervisor, eureka
    target["progress"] = {"containers": container_count(STACKS[key]["project"]),
                          "eureka_up": eureka is not None, "services": len(eureka or []),
                          "philosophers_up": sum(1 for s in statuses if s is not None),
                          "monitor_up": bool(target.get("monitor_up"))}
    if events is not None:
        target["monitor_up"] = True
        target["event_count"] = len(events)
        target["events"] = sorted(events, key=lambda e: (e["timestamp"], e["logicalClock"]))[-8:]
        target["owners"] = holders(events)
        if events:
            report = analyse(events)
            target["analysis"] = {"overlaps": report["overlaps"], "meals": sum(report["meals"].values()),
                                  "wait_mean_s": report["wait_mean_s"], "wait_max_s": report["wait_max_s"]}


def poller():
    counter = 0
    while True:
        try:
            if state["phase"] in ("démarrage", "en marche"):
                with ThreadPoolExecutor(max_workers=2) as pool:
                    list(pool.map(lambda k: poll_stack(k, counter), STACKS))
                if state["phase"] == "démarrage" and all(live[k].get("event_count", 0) > 0 for k in STACKS):
                    set_state(phase="en marche")
        except Exception:  # noqa: BLE001
            pass
        counter += 1
        time.sleep(1)


def api():
    with guard:
        current = dict(state)
    return {"phase": current["phase"], "busy": current["busy"], "message": current["message"],
            "elapsed": int(time.time() - current["since"]),
            "stacks": {k: {"title": STACKS[k]["title"], **live[k]} for k in STACKS}}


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
            with open(os.path.join(HERE, "comparaison.html"), "rb") as file:
                self._send(file.read(), "text/html; charset=utf-8")

    def do_POST(self):
        if state["busy"]:
            self._send(b'{"ok":false}', "application/json", 409)
            return
        if self.path == "/start":
            state["busy"] = True
            threading.Thread(target=start, daemon=True).start()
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
    print(f"Comparaison : http://localhost:{PORT}  (Ctrl+C pour quitter)")
    print("Les conteneurs lancés restent actifs : utilise le bouton « Arrêter » avant de quitter.")
    if not os.environ.get("DEMO_NO_BROWSER"):
        threading.Timer(1.0, lambda: webbrowser.open(f"http://localhost:{PORT}")).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
