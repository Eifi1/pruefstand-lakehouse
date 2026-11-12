import numpy as np
import pytest

from pruefstand_lakehouse import auswertung


def sinus(frequenz_hz, dauer_s, rate_hz, amplitude=1000.0, rauschen=0.0, seed=0):
    zeit = np.arange(int(dauer_s * rate_hz)) / rate_hz
    kraft = amplitude * np.sin(2 * np.pi * frequenz_hz * zeit)
    kraft += np.random.default_rng(seed).normal(0, rauschen * amplitude, len(zeit))
    return zeit, kraft


@pytest.mark.parametrize("frequenz, dauer, rate", [(2, 20, 1000), (5, 20, 500), (5, 20, 2000)])
def test_zyklen_ohne_rauschen(frequenz, dauer, rate):
    _, kraft = sinus(frequenz, dauer, rate)
    assert auswertung.zyklen_zaehlen(kraft) == frequenz * dauer


def test_rauschen_erzeugt_keine_zusaetzlichen_zyklen():
    _, kraft = sinus(2, 20, 1000, rauschen=0.05)
    assert auswertung.zyklen_zaehlen(kraft) == 40


def test_konstante_last_hat_keine_zyklen():
    assert auswertung.zyklen_zaehlen(np.full(1000, 5.0)) == 0
    assert auswertung.zyklen_zaehlen(np.array([])) == 0


def test_kennwerte():
    zeit, kraft = sinus(2, 20, 1000, amplitude=6000.0)
    k = auswertung.kennwerte(zeit, kraft, kraft / 25_000, np.full(len(zeit), 40.0))
    assert k["punkte"] == 20_000
    assert k["abtastrate_hz"] == pytest.approx(1000)
    assert k["lastamplitude_n"] == pytest.approx(6000, rel=1e-3)
    assert k["zyklen"] == 40
    assert k["temperatur_ende_c"] == pytest.approx(40.0)
