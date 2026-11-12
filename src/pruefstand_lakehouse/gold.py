"""Gold: Kennwerte je Versuch.

Aus lake.silber.messwerte entsteht lake.gold.kennwerte mit einer Zeile je Versuch:
Dauer, Abtastrate, Lastamplitude, Zyklenzahl, Temperatur am Ende.

Die Numerik steht in auswertung.py. Spark teilt die Messwerte nach Versuch auf und ruft
die Funktion je Versuch mit einem pandas-DataFrame auf (applyInPandas). So bleibt die
Berechnung normales numpy und läuft trotzdem über alle Versuche parallel.
"""

from __future__ import annotations

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pruefstand_lakehouse import auswertung
from pruefstand_lakehouse.spark import sitzung

SCHEMA = (
    "versuch_id string, punkte int, dauer_s double, abtastrate_hz double, "
    "kraft_max_n double, kraft_min_n double, lastamplitude_n double, zyklen int, "
    "frequenz_hz double, weg_spanne_mm double, temperatur_ende_c double"
)


def _je_versuch(pdf: pd.DataFrame) -> pd.DataFrame:
    pdf = pdf.sort_values("idx")
    k = auswertung.kennwerte(
        pdf["zeit_s"].to_numpy(),
        pdf["kraft_n"].to_numpy(),
        pdf["weg_mm"].to_numpy(),
        pdf["temperatur_c"].to_numpy(),
    )
    return pd.DataFrame([{"versuch_id": pdf["versuch_id"].iloc[0], **k}])


def lauf(spark: SparkSession) -> int:
    """Berechnet Gold neu. Gibt die Zahl der Versuche zurück."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
    kennwerte = spark.table("lake.silber.messwerte").groupBy("versuch_id").applyInPandas(_je_versuch, SCHEMA)
    stamm = spark.table("lake.silber.versuche").select("versuch_id", "pruefstand", "pruefling", "software")
    (
        kennwerte.join(F.broadcast(stamm), "versuch_id")
        .select("pruefstand", "versuch_id", "pruefling", "software", *[c for c in kennwerte.columns if c != "versuch_id"])
        .writeTo("lake.gold.kennwerte")
        .using("iceberg")
        .createOrReplace()
    )
    gold = spark.table("lake.gold.kennwerte")
    print(f"Gold: Kennwerte für {gold.count()} Versuche")
    (
        gold.select("versuch_id", "software", "abtastrate_hz", F.round("lastamplitude_n").alias("amplitude_n"),
                    "zyklen", "frequenz_hz", F.round("temperatur_ende_c", 1).alias("temp_ende_c"))
        .orderBy("versuch_id")
        .show(30)
    )
    return gold.count()


def main() -> None:
    spark = sitzung()
    lauf(spark)
    spark.stop()


if __name__ == "__main__":
    main()
