"""Dateiwächter: startet die Pipeline, sobald neue TDMS-Dateien im Landing-Ordner liegen.

Ein Prüfstandsprogramm schreibt eine Datei nicht in einem Zug. Der Wächter wartet deshalb,
bis eine Weile lang kein Ereignis mehr kam (Ruhezeit), und startet erst dann. Mehrere
Dateien, die kurz nacheinander eintreffen, ergeben so einen einzigen Lauf.

Verpasste Ereignisse sind kein Problem: Bronze vergleicht bei jedem Lauf den Ordner mit
dem Bestand und liest alles ein, was fehlt. Beim Start läuft die Pipeline deshalb einmal.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer

LANDING = Path("data/landing")


class TdmsEreignisse(FileSystemEventHandler):
    """Merkt sich, wann zuletzt eine TDMS-Datei angelegt, geändert oder verschoben wurde."""

    def __init__(self) -> None:
        self.offen: set[str] = set()
        self.zuletzt = 0.0

    def _merke(self, pfad: str) -> None:
        if pfad.endswith(".tdms"):
            self.offen.add(pfad)
            self.zuletzt = time.monotonic()

    def on_created(self, event: FileSystemEvent) -> None:
        self._merke(str(event.src_path))

    def on_modified(self, event: FileSystemEvent) -> None:
        self._merke(str(event.src_path))

    def on_moved(self, event: FileSystemEvent) -> None:
        self._merke(str(event.dest_path))


def pipeline_starten() -> int:
    """Startet die Pipeline als eigenen Prozess, damit ein Fehler den Wächter nicht beendet."""
    return subprocess.run([sys.executable, "-m", "pruefstand_lakehouse.pipeline"]).returncode


def main() -> None:
    ap = argparse.ArgumentParser(description="Landing-Ordner beobachten und die Pipeline auslösen.")
    ap.add_argument("--ordner", type=Path, default=LANDING)
    ap.add_argument("--ruhe", type=float, default=3.0, help="Sekunden ohne Ereignis, bevor die Pipeline startet")
    a = ap.parse_args()

    a.ordner.mkdir(parents=True, exist_ok=True)
    ereignisse = TdmsEreignisse()
    beobachter = Observer()
    beobachter.schedule(ereignisse, str(a.ordner), recursive=True)
    beobachter.start()
    print(f"Wächter beobachtet {a.ordner.absolute()} (Ruhezeit {a.ruhe} s). Beenden mit Strg+C.", flush=True)

    print("Nachlauf beim Start", flush=True)
    pipeline_starten()
    try:
        while True:
            time.sleep(0.5)
            if ereignisse.offen and time.monotonic() - ereignisse.zuletzt >= a.ruhe:
                anzahl = len(ereignisse.offen)
                ereignisse.offen.clear()
                print(f"{anzahl} neue oder geänderte Datei(en), starte Pipeline", flush=True)
                code = pipeline_starten()
                print(f"Pipeline beendet mit Code {code}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        beobachter.stop()
        beobachter.join()


if __name__ == "__main__":
    main()
