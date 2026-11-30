"""Analyse les traces du moniteur : exclusion mutuelle, repas et temps d'attente.

Usage : python scripts/analyse_traces.py [URL ou fichier JSON]
Par défaut : http://localhost:8090/monitor/events

Les horodatages viennent des conteneurs ; la comparaison n'a de sens que s'ils
partagent la même horloge (un seul hôte Docker).
"""
import json
import re
import sys
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime


def parse_time(text):
    match = re.match(r"(.*?)(?:\.(\d+))?Z$", text)
    seconds = datetime.fromisoformat(match.group(1) + "+00:00").timestamp()
    return seconds + float("0." + (match.group(2) or "0"))


def load(source):
    if source.startswith("http"):
        with urllib.request.urlopen(source, timeout=15) as response:
            return json.load(response)
    with open(source, encoding="utf-8") as file:
        return json.load(file)


def analyse(events, skip_cycles=1):
    """skip_cycles : cycles de démarrage ignorés pour les temps d'attente."""
    events = sorted(events, key=lambda e: (parse_time(e["timestamp"]), e["logicalClock"]))
    opened, intervals, hungry, first_meal = {}, defaultdict(list), {}, {}
    actions = Counter()
    for event in events:
        who, cycle, action = event["philosopher"], event["cycle"], event["action"]
        moment = parse_time(event["timestamp"])
        if action:
            actions[action] += 1
        if event["state"] == "HUNGRY":
            hungry.setdefault((who, cycle), moment)
        if action == "FORK_ACQUIRED":
            opened[(who, cycle, event["fork"])] = moment
            first_meal.setdefault((who, cycle), moment)
        elif action == "FORK_RELEASED":
            start = opened.pop((who, cycle, event["fork"]), None)
            if start is not None:
                intervals[event["fork"]].append((start, moment, who))

    overlaps = []
    for fork, spans in intervals.items():
        spans.sort()
        for index, (start, end, who) in enumerate(spans):
            for other_start, _, other in spans[index + 1:]:
                if other_start >= end:
                    break
                if other != who:
                    overlaps.append((fork, who, other))

    waits = defaultdict(list)
    for key, start in hungry.items():
        if key in first_meal and key[1] > skip_cycles:
            waits[key[0]].append(first_meal[key] - start)
    all_waits = sorted(w for values in waits.values() for w in values)

    meals = Counter(who for who, _ in first_meal)
    starts = [s for spans in intervals.values() for s, _, _ in spans]
    ends = [e for spans in intervals.values() for _, e, _ in spans]
    return {
        "events": len(events),
        "meals": dict(sorted(meals.items())),
        "fork_uses": sum(len(v) for v in intervals.values()),
        "unfinished_fork_uses": len(opened),
        "overlaps": len(overlaps),
        "overlap_examples": overlaps[:3],
        "wait_mean_s": round(sum(all_waits) / len(all_waits), 3) if all_waits else None,
        "wait_p95_s": round(all_waits[int(0.95 * (len(all_waits) - 1))], 3) if all_waits else None,
        "wait_max_s": round(all_waits[-1], 3) if all_waits else None,
        "mean_wait_by_philosopher_s": {
            who: round(sum(v) / len(v), 3) for who, v in sorted(waits.items())},
        "dining_duration_s": round(max(ends) - min(starts), 1) if starts else None,
        "token_transfers": actions.get("TOKEN_SENT", 0),
        "refused_or_aborted": actions.get("MEAL_ABORTED", 0),
    }


if __name__ == "__main__":
    url = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8090/monitor/events"
    report = analyse(load(url))
    print(json.dumps(report, indent=2, ensure_ascii=False))
    if report["fork_uses"] == 0:
        sys.exit("Aucune utilisation de fourchette dans la trace : rien n'a été vérifié.")
    if report["overlaps"]:
        sys.exit("Exclusion mutuelle violée.")
