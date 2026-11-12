"""Kennwerte eines Versuchs aus den vereinheitlichten Signalen.

Reine Numerik mit numpy, ohne Spark. Gold ruft diese Funktionen je Versuch auf.
"""

from __future__ import annotations

import numpy as np


def zyklen_zaehlen(kraft: np.ndarray, anteil: float = 0.5) -> int:
    """Lastzyklen mit Hysterese zählen.

    Ein Zyklus zählt, wenn die Kraft die obere Schwelle erreicht, nachdem sie zuvor unter
    der unteren Schwelle lag. Die Schwellen liegen bei +/- anteil der Amplitude um den Mittelwert.
    Ein einfacher Nulldurchgang würde durch Messrauschen mehrfach zählen.
    """
    if len(kraft) == 0:
        return 0
    mitte = (kraft.max() + kraft.min()) / 2
    amplitude = (kraft.max() - kraft.min()) / 2
    if amplitude == 0:
        return 0
    oben = kraft > mitte + anteil * amplitude
    unten = kraft < mitte - anteil * amplitude
    # Zustand je Messpunkt: +1 oben, -1 unten, 0 dazwischen. Dazwischen gilt der letzte Zustand.
    zustand = np.where(oben, 1, np.where(unten, -1, 0))
    gesetzt = zustand[zustand != 0]
    if len(gesetzt) == 0:
        return 0
    # Gezählt wird jede Lastspitze: jeder Wechsel von unten nach oben, dazu die erste
    # Spitze, wenn der Versuch mit steigender Last beginnt.
    wechsel_nach_oben = (gesetzt[1:] == 1) & (gesetzt[:-1] == -1)
    return int(wechsel_nach_oben.sum()) + int(gesetzt[0] == 1)


def kennwerte(zeit: np.ndarray, kraft: np.ndarray, weg: np.ndarray, temperatur: np.ndarray) -> dict:
    """Kennwerte eines Versuchs. Die Felder müssen nach der Zeit sortiert sein."""
    dauer = float(zeit[-1] - zeit[0])
    schritt = float(np.median(np.diff(zeit)))
    zyklen = zyklen_zaehlen(kraft)
    ende = max(1, len(temperatur) // 20)  # letzte 5 % der Laufzeit
    return {
        "punkte": int(len(zeit)),
        "dauer_s": dauer,
        "abtastrate_hz": round(1 / schritt, 3),
        "kraft_max_n": float(kraft.max()),
        "kraft_min_n": float(kraft.min()),
        "lastamplitude_n": float((kraft.max() - kraft.min()) / 2),
        "zyklen": zyklen,
        "frequenz_hz": round(zyklen / dauer, 3) if dauer > 0 else 0.0,
        "weg_spanne_mm": float(weg.max() - weg.min()),
        "temperatur_ende_c": float(temperatur[-ende:].mean()),
    }
