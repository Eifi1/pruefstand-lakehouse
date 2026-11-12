# pruefstand-lakehouse

Übungsprojekt: Messdaten von Prüfständen in einem kleinen Data Lakehouse.
Alle Daten sind synthetisch und werden vom Projekt selbst erzeugt.

## Idee

Drei erfundene Prüfstandsprogramme schreiben dieselbe Messung (Kraft, Weg, Temperatur
eines Dauerlaufs) in drei verschiedenen Formen als TDMS-Datei: andere Gruppen- und
Kanalnamen, andere Abtastraten, einmal mit Zeitkanal und einmal mit der Zeit als
Eigenschaft des Kanals. Die Pipeline führt sie in Stufen zusammen.

```
TDMS-Dateien ──► Bronze ──────► Silber ───────────► Gold
data/landing     roh, wie       erkannt nach        Kennwerte
je Prüfstand     geschrieben    Regeln, einheit-    je Versuch
                                liche Signale
     ▲
  Wächter: startet die Kette, sobald neue Dateien eintreffen
```

| Stufe  | Tabellen | Inhalt |
|--------|----------|--------|
| Bronze | `lake.bronze.dateien`, `lake.bronze.messwerte` | Rohdaten unverändert. Lädt nur neue Dateien nach, jeder Lauf ist ein Snapshot. |
| Silber | `lake.silber.versuche`, `lake.silber.messwerte` | Programm nach Regeln erkannt, Kanäle auf einheitliche Signale abgebildet, Zeitachse hergestellt, Datentypen verkleinert. Nicht erkannte Dateien bleiben als `unbekannt` sichtbar. |
| Gold   | `lake.gold.kennwerte` | Je Versuch: Dauer, Abtastrate, Lastamplitude, Zyklenzahl (mit Hysterese gezählt), Temperatur am Ende. |

## Aufbau

| Datei | Aufgabe |
|-------|---------|
| `generator.py` | erzeugt die synthetischen TDMS-Dateien |
| `spark.py` | Spark-Sitzung mit lokalem Iceberg-Katalog |
| `bronze.py`, `silber.py`, `gold.py` | die drei Stufen |
| `regeln.py` | Erkennungsregeln und Kanalzuordnung als Daten, ohne Spark |
| `auswertung.py` | Kennwerte und Zyklenzählung mit numpy, ohne Spark |
| `pipeline.py` | alle Stufen in einer Spark-Sitzung |
| `waechter.py` | beobachtet den Landing-Ordner und löst die Pipeline aus |
| `definitions.py` | dieselbe Kette als Dagster-Assets |
| `abfragen.py` | Beispielabfragen inklusive Snapshots und Zeitreise |
| `infra/main.tf` | Entwurf der Ablage in Azure (Data Lake Storage Gen2), noch nicht geprüft |

## Werkzeuge

Python 3.11 (uv), npTDMS, PySpark 3.5, Apache Iceberg 1.6 mit lokalem Katalog unter
`data/warehouse`, Dagster, watchdog, pytest. Spark braucht Java 17.

## Ausführen

```bash
uv sync
uv run daten-erzeugen --fremd   # 18 TDMS-Dateien plus eine eines unbekannten Programms
uv run pipeline                 # Bronze, Silber, Gold
uv run abfragen                 # Kennwerte, unbekannte Dateien, Snapshots
uv run pytest                   # Tests für Regeln und Auswertung
```

Nachladen zeigen:

```bash
uv run waechter                              # in einem Terminal
uv run daten-erzeugen --ab 4 --laeufe 1      # in einem zweiten: sechs neue Dateien
```

Mit Dagster:

```bash
uv run dagster dev -m pruefstand_lakehouse.definitions
```

## Bewusste Vereinfachungen

- Der Katalog ist ein Ordner auf der Platte. In einer echten Umgebung wären es ein
  Speicherkonto und ein Katalogdienst. Die Änderung beschränkt sich auf `spark.py`.
- Silber und Gold werden bei jedem Lauf vollständig neu berechnet. Bei grossen Beständen
  würde man nur neue Versuche nachführen (`MERGE INTO`).
- Die Messwerte liegen in Bronze im Langformat (eine Zeile je Messpunkt und Kanal). Das ist
  einfach und für jedes Programm gleich, kostet aber Platz.
- Icebergs beschleunigter Parquet-Leser ist abgeschaltet, weil er mit OpenJDK 17.0.21 unter
  WSL abstürzte.
- `infra/main.tf` ist ein Entwurf und wurde noch nie angewendet.
