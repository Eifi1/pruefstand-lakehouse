"""Silber: Dateien erkennen und Messwerte vereinheitlichen.

Aus Bronze entstehen zwei Iceberg-Tabellen:

  lake.silber.versuche   eine Zeile je Datei: erkanntes Programm, Prüfstand, Versuch, Prüfling
  lake.silber.messwerte  eine Zeile je Messpunkt, eine Spalte je Signal, mit Zeitachse

Was hier geschieht:
  1. Klassifikation nach Regeln (regeln.py): Welches Programm schrieb die Datei?
  2. Kanalnamen auf einheitliche Signale abbilden (Kraft_N, Force, F -> kraft_n).
  3. Zeitachse herstellen: aus dem Zeitkanal oder, bei Waveform-Dateien, aus Startwert
     und Schrittweite.
  4. Datentypen verkleinern: Messwerte als float (32 Bit), Zähler als int.

Dateien, die keine Regel erkennt, landen in versuche mit software = "unbekannt" und
haben keine Zeilen in messwerte. So bleibt sichtbar, was fehlt.

Silber wird bei jedem Lauf vollständig neu berechnet. Bei grossen Beständen würde man
nur die neuen Dateien nachführen (MERGE INTO).
"""

from __future__ import annotations

import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from pruefstand_lakehouse import regeln
from pruefstand_lakehouse.spark import sitzung

BESCHREIBUNG = StructType([
    StructField("software", StringType()),
    StructField("pruefstand", StringType()),
    StructField("versuch_id", StringType()),
    StructField("pruefling", StringType()),
    StructField("wf_start", DoubleType()),
    StructField("wf_schritt", DoubleType()),
])


@F.udf(BESCHREIBUNG)
def beschreibe(eigenschaften: str, kanaele: str) -> dict:
    """Wendet die Regeln auf eine Zeile aus bronze.dateien an."""
    return regeln.beschreibe(json.loads(eigenschaften), json.loads(kanaele))


def lauf(spark: SparkSession) -> int:
    """Berechnet Silber neu. Gibt die Zahl der erkannten Versuche zurück."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silber")

    # 1. Klassifikation und Stammdaten je Datei
    versuche = (
        spark.table("lake.bronze.dateien")
        .withColumn("b", beschreibe("eigenschaften", "kanaele"))
        .select("datei", "ordner", "b.*", "eingelesen_am")
    )
    versuche.writeTo("lake.silber.versuche").using("iceberg").createOrReplace()
    versuche = spark.table("lake.silber.versuche")
    erkannt = versuche.where(F.col("software") != regeln.UNBEKANNT)

    # 2. Kanäle auf Signale abbilden: Die Regeln sind eine kleine Tabelle, der Rest ist ein Join
    zuordnung = spark.createDataFrame(regeln.zuordnung(), "software string, gruppe string, kanal string, signal string")
    lang = (
        spark.table("lake.bronze.messwerte")
        .join(F.broadcast(erkannt.select("datei", "software")), "datei")
        .join(F.broadcast(zuordnung), ["software", "gruppe", "kanal"])
        .select("datei", "idx", "signal", "wert")
    )

    # Eine Zeile je Messpunkt, eine Spalte je Signal
    breit = lang.groupBy("datei", "idx").pivot("signal", regeln.SIGNALE).agg(F.first("wert"))

    # 3. Zeitachse und 4. Datentypen
    messwerte = (
        breit.join(F.broadcast(erkannt.select("datei", "pruefstand", "versuch_id", "wf_start", "wf_schritt")), "datei")
        .select(
            "pruefstand",
            "versuch_id",
            F.col("idx").cast("int").alias("idx"),
            F.coalesce("zeit", F.col("wf_start") + F.col("idx") * F.col("wf_schritt")).alias("zeit_s"),
            F.col("kraft").cast("float").alias("kraft_n"),
            F.col("weg").cast("float").alias("weg_mm"),
            F.col("temperatur").cast("float").alias("temperatur_c"),
            F.col("zyklus").cast("int").alias("zyklus"),
        )
    )
    (
        messwerte.writeTo("lake.silber.messwerte")
        .using("iceberg")
        .partitionedBy("pruefstand")
        .createOrReplace()
    )

    n_erkannt = erkannt.count()
    n_unbekannt = versuche.count() - n_erkannt
    print(f"Silber: {n_erkannt} Versuche erkannt, {n_unbekannt} unbekannt, "
          f"{spark.table('lake.silber.messwerte').count()} Messpunkte")
    versuche.groupBy("software").count().orderBy("software").show()
    return n_erkannt


def main() -> None:
    spark = sitzung()
    lauf(spark)
    spark.stop()


if __name__ == "__main__":
    main()
