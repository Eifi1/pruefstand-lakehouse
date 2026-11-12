"""Bronze: Rohdaten unverändert in den Lake übernehmen.

Zwei Iceberg-Tabellen:

  lake.bronze.dateien    eine Zeile je TDMS-Datei: Pfad, Grösse, Eigenschaften, Kanalliste
  lake.bronze.messwerte  eine Zeile je Messpunkt: Datei, Gruppe, Kanal, Index, Wert

Bronze deutet nichts. Kanalnamen, Einheiten und Zeitachsen bleiben so, wie das
Prüfstandsprogramm sie geschrieben hat. Die Vereinheitlichung ist Aufgabe von Silber.

Bronze lädt nur nach: Eingelesen werden die Dateien, deren Pfad noch nicht in
bronze.dateien steht. Jeder Lauf hängt an und erzeugt einen neuen Iceberg-Snapshot.

Das Lesen der Dateien läuft über mapInPandas: Spark verteilt die Liste der Pfade, und
jeder Arbeiter öffnet seine Dateien selbst mit npTDMS. So skaliert das Einlesen mit der
Zahl der Dateien, statt alles über den Treiber zu ziehen.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

import pandas as pd
from nptdms import TdmsFile
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pruefstand_lakehouse.spark import sitzung

LANDING = Path("data/landing")

SCHEMA_DATEIEN = (
    "datei string, pfad string, ordner string, groesse_bytes long, "
    "eigenschaften string, kanaele string"
)
SCHEMA_MESSWERTE = "datei string, gruppe string, kanal string, idx long, wert double"


def _dateien(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
    """Metadaten je Datei. Liest nur den Kopf, nicht die Messwerte."""
    for batch in batches:
        zeilen = []
        for pfad in batch["pfad"]:
            p = Path(pfad)
            with TdmsFile.open(p) as tdms:
                kanaele = [
                    {
                        "gruppe": g.name,
                        "kanal": k.name,
                        "datentyp": str(k.dtype),
                        "laenge": len(k),
                        "eigenschaften": {n: str(w) for n, w in k.properties.items()},
                    }
                    for g in tdms.groups()
                    for k in g.channels()
                ]
                eigenschaften = {n: str(w) for n, w in tdms.properties.items()}
            zeilen.append({
                "datei": p.name,
                "pfad": str(p),
                "ordner": p.parent.name,
                "groesse_bytes": p.stat().st_size,
                "eigenschaften": json.dumps(eigenschaften, ensure_ascii=False),
                "kanaele": json.dumps(kanaele, ensure_ascii=False),
            })
        yield pd.DataFrame(zeilen)


def _messwerte(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
    """Messwerte je Kanal im Langformat."""
    for batch in batches:
        for pfad in batch["pfad"]:
            p = Path(pfad)
            with TdmsFile.open(p) as tdms:
                for g in tdms.groups():
                    for k in g.channels():
                        werte = k[:]
                        yield pd.DataFrame({
                            "datei": p.name,
                            "gruppe": g.name,
                            "kanal": k.name,
                            "idx": range(len(werte)),
                            "wert": werte.astype("float64"),
                        })


def tabellen_anlegen(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS lake.bronze.dateien ({SCHEMA_DATEIEN}, eingelesen_am timestamp)
        USING iceberg
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS lake.bronze.messwerte ({SCHEMA_MESSWERTE})
        USING iceberg PARTITIONED BY (datei)
    """)


def neue_pfade(spark: SparkSession, landing: Path = LANDING) -> list[str]:
    """Pfade im Landing-Ordner, die noch nicht eingelesen sind."""
    vorhanden = sorted(str(p.absolute()) for p in landing.rglob("*.tdms"))
    bekannt = {z.pfad for z in spark.table("lake.bronze.dateien").select("pfad").collect()}
    return [p for p in vorhanden if p not in bekannt]


def lauf(spark: SparkSession, landing: Path = LANDING) -> int:
    """Liest neue Dateien ein. Gibt die Zahl der neuen Dateien zurück."""
    tabellen_anlegen(spark)
    neu = neue_pfade(spark, landing)
    if not neu:
        print("Bronze: keine neuen Dateien")
        return 0
    quelle = spark.createDataFrame([(p,) for p in neu], "pfad string").repartition(4).cache()

    dateien = quelle.mapInPandas(_dateien, SCHEMA_DATEIEN).withColumn("eingelesen_am", F.current_timestamp())
    dateien.writeTo("lake.bronze.dateien").append()
    quelle.mapInPandas(_messwerte, SCHEMA_MESSWERTE).writeTo("lake.bronze.messwerte").append()
    quelle.unpersist()

    print(f"Bronze: {len(neu)} neue Dateien, "
          f"{spark.table('lake.bronze.dateien').count()} Dateien und "
          f"{spark.table('lake.bronze.messwerte').count()} Messpunkte im Bestand")
    return len(neu)


def main() -> None:
    spark = sitzung()
    lauf(spark)
    spark.stop()


if __name__ == "__main__":
    main()
