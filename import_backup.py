"""Importiert ein Backup aus der App ("Lebensplanung-Backup-JJJJ-MM-TT.json") in den lokalen Speicher.

Aufruf:  python import_backup.py Lebensplanung-Backup-2026-12-04.json
Vorhandene Dokumente mit gleicher ID werden überschrieben, andere bleiben erhalten.
"""

import json
import sys
import time

from app import conn, init_storage


def main(path):
    backup = json.load(open(path, encoding="utf-8"))
    daten = backup.get("daten")
    if not isinstance(daten, dict):
        sys.exit("Keine gültige Backup-Datei (Feld 'daten' fehlt).")
    init_storage()
    n = 0
    with conn() as c:
        for coll, docs in daten.items():
            for did, data in (docs or {}).items():
                c.execute(
                    "INSERT INTO docs(path, coll, id, data, updated) VALUES (?,?,?,?,?) "
                    "ON CONFLICT(path) DO UPDATE SET data = excluded.data, updated = excluded.updated",
                    (f"{coll}/{did}", coll, did, json.dumps(data), time.time()),
                )
                n += 1
    print(f"{n} Dokumente importiert.")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])
