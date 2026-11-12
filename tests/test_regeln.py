from pruefstand_lakehouse import regeln


def kanaele(gruppe, *namen, **eigenschaften):
    return [{"gruppe": gruppe, "kanal": n, "eigenschaften": eigenschaften} for n in namen]


def test_erkennt_die_drei_programme():
    assert regeln.klassifiziere(kanaele("Messung", "Zeit_s", "Kraft_N", "Weg_mm", "Temp_C")) == "RigControl"
    assert regeln.klassifiziere(kanaele("Data", "Force", "Displacement", "Temperature")) == "TestSuite"
    assert regeln.klassifiziere(kanaele("raw", "t", "F", "s", "T", "cycle")) == "DuraLab"


def test_fremde_struktur_ist_unbekannt():
    assert regeln.klassifiziere(kanaele("Log", "load", "stroke")) == regeln.UNBEKANNT
    assert regeln.klassifiziere([]) == regeln.UNBEKANNT


def test_richtige_kanaele_in_falscher_gruppe_reichen_nicht():
    assert regeln.klassifiziere(kanaele("Data", "Zeit_s", "Kraft_N")) == regeln.UNBEKANNT


def test_stammdaten_werden_einheitlich_benannt():
    b = regeln.beschreibe({"Station": "PS05", "Run": "PS05-V001", "Part": "LG-1"}, kanaele("raw", "t", "F"))
    assert (b["software"], b["pruefstand"], b["versuch_id"], b["pruefling"]) == ("DuraLab", "PS05", "PS05-V001", "LG-1")
    assert b["wf_schritt"] is None  # DuraLab hat einen Zeitkanal


def test_waveform_liefert_die_zeitachse():
    k = kanaele("Data", "Force", wf_start_offset="0.0", wf_increment="0.002")
    b = regeln.beschreibe({"rig": "PS03", "test_id": "PS03-V001", "specimen": "LG-2"}, k)
    assert b["software"] == "TestSuite"
    assert (b["wf_start"], b["wf_schritt"]) == (0.0, 0.002)


def test_jede_regel_bildet_auf_ein_bekanntes_signal_ab():
    for _software, _gruppe, _kanal, signal in regeln.zuordnung():
        assert signal in regeln.SIGNALE
