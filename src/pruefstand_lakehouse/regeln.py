"""Regeln: Welches Prüfstandsprogramm hat eine Datei geschrieben, und was bedeutet welcher Kanal?

Die Regeln sind Daten, kein Code. Ein neues Programm ist ein neuer Eintrag in PROGRAMME.
Erkannt wird an der Struktur der Datei (Gruppe und Pflichtkanäle), nicht an einem Namen
im Dateikopf: Auf den darf man sich bei echten Prüfständen nicht verlassen.

Diese Datei kennt weder Spark noch TDMS. Sie lässt sich deshalb ohne beides testen.
"""

from __future__ import annotations

from dataclasses import dataclass

UNBEKANNT = "unbekannt"
SIGNALE = ["zeit", "kraft", "weg", "temperatur", "zyklus"]


@dataclass(frozen=True)
class Programm:
    name: str
    gruppe: str
    kanaele: dict[str, str]     # Kanalname in der Datei -> einheitliches Signal
    pflicht: frozenset[str]     # diese Kanäle müssen vorhanden sein
    stammdaten: dict[str, str]  # einheitlicher Name -> Eigenschaft im Dateikopf


PROGRAMME = [
    Programm(
        name="RigControl",
        gruppe="Messung",
        kanaele={"Zeit_s": "zeit", "Kraft_N": "kraft", "Weg_mm": "weg", "Temp_C": "temperatur"},
        pflicht=frozenset({"Zeit_s", "Kraft_N"}),
        stammdaten={"pruefstand": "Pruefstand", "versuch_id": "Versuch", "pruefling": "Pruefling"},
    ),
    Programm(
        name="TestSuite",
        gruppe="Data",
        kanaele={"Force": "kraft", "Displacement": "weg", "Temperature": "temperatur"},
        pflicht=frozenset({"Force"}),
        stammdaten={"pruefstand": "rig", "versuch_id": "test_id", "pruefling": "specimen"},
    ),
    Programm(
        name="DuraLab",
        gruppe="raw",
        kanaele={"t": "zeit", "F": "kraft", "s": "weg", "T": "temperatur", "cycle": "zyklus"},
        pflicht=frozenset({"t", "F"}),
        stammdaten={"pruefstand": "Station", "versuch_id": "Run", "pruefling": "Part"},
    ),
]

NACH_NAME = {p.name: p for p in PROGRAMME}


def klassifiziere(kanaele: list[dict]) -> str:
    """Name des Programms oder "unbekannt".

    kanaele ist die Kanalliste aus bronze.dateien: je Kanal ein Dict mit "gruppe" und "kanal".
    """
    for p in PROGRAMME:
        vorhanden = {k["kanal"] for k in kanaele if k["gruppe"] == p.gruppe}
        if p.pflicht <= vorhanden:
            return p.name
    return UNBEKANNT


def beschreibe(eigenschaften: dict, kanaele: list[dict]) -> dict:
    """Programm, Stammdaten und Zeitachse einer Datei in einheitlicher Form."""
    name = klassifiziere(kanaele)
    ergebnis = {"software": name, "pruefstand": None, "versuch_id": None, "pruefling": None,
                "wf_start": None, "wf_schritt": None}
    if name == UNBEKANNT:
        return ergebnis
    p = NACH_NAME[name]
    for ziel, quelle in p.stammdaten.items():
        ergebnis[ziel] = eigenschaften.get(quelle)
    # Ohne Zeitkanal steht die Zeitachse als Eigenschaft am Kraftkanal (Waveform)
    if "zeit" not in p.kanaele.values():
        kraftkanal = next(k for k, s in p.kanaele.items() if s == "kraft")
        eig = next(k["eigenschaften"] for k in kanaele if k["gruppe"] == p.gruppe and k["kanal"] == kraftkanal)
        ergebnis["wf_start"] = float(eig.get("wf_start_offset", 0.0))
        ergebnis["wf_schritt"] = float(eig["wf_increment"])
    return ergebnis


def zuordnung() -> list[tuple[str, str, str, str]]:
    """Alle Regeln als Tabelle: (software, gruppe, kanal, signal)."""
    return [(p.name, p.gruppe, kanal, signal) for p in PROGRAMME for kanal, signal in p.kanaele.items()]
