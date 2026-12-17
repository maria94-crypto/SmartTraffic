"""P4. Publier les CSV dans l'ordre, sans changer les originaux."""
import argparse
import csv
import os
import time
from pathlib import Path
from datetime import datetime

BASE = Path(__file__).resolve().parents[1] / "data" / "streaming"


def verify(base=BASE):
    files = sorted((base / "ready").glob("traffic_*.csv"))
    with (base / "streaming_data.csv").open(encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        rows = list(reader)
    if not files or len(files) != len(rows):
        raise ValueError(f"{len(files)} fichiers pour {len(rows)} observations")
    previous = None
    for file, row in zip(files, rows):
        with file.open(encoding="utf-8-sig", newline="") as f:
            if list(csv.reader(f)) != [header, row]:
                raise ValueError(f"Contenu différent dans {file.name}")
        current = datetime.fromisoformat(row[0])
        if previous and current <= previous:
            raise ValueError(f"Ordre invalide dans {file.name}")
        previous = current
    print(f"OK - {len(files)} CSV vérifiés du {rows[0][0]} au {rows[-1][0]}")
    return files


def simulate(limit=None, interval=5, base=BASE, stop=lambda: False):
    files = verify(base)
    target = base / "input"
    target.mkdir(exist_ok=True)
    sent = 0
    for file in files:
        dest = target / file.name
        if dest.exists():
            if dest.read_bytes() != file.read_bytes():
                raise ValueError(f"Copie différente dans {dest}")
            continue
        if sent:
            deadline = time.monotonic() + interval
            while time.monotonic() < deadline and not stop():
                time.sleep(0.2)
        if stop():
            break
        # Spark ignore les fichiers cachés pendant la copie.
        tmp = target / ("." + file.name + ".tmp")
        tmp.write_bytes(file.read_bytes())
        os.replace(tmp, dest)
        sent += 1
        print(f"{sent} -> {dest.name}", flush=True)
        if sent == limit:
            break
    print(f"{sent} nouveaux fichiers déposés dans input")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--limit", type=int, help="Nombre de nouveaux CSV")
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error("--limit doit être positif")
    try:
        if args.check:
            verify()
        else:
            simulate(args.limit)
    except KeyboardInterrupt:
        print("Simulation arrêtée. Relancer pour continuer.")
