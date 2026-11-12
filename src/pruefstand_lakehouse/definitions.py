"""Orchestrierung mit Dagster.

Jede Stufe ist ein "Asset": ein Datenbestand, den Dagster kennt, mit seinen Abhängigkeiten.
Dagster leitet daraus die Reihenfolge ab und zeigt, welcher Bestand wann zuletzt
berechnet wurde. Die Arbeit selbst steht in bronze.py, silber.py und gold.py.

  uv run dagster dev -m pruefstand_lakehouse.definitions      Oberfläche im Browser
  uv run dagster asset materialize --select '*' -m pruefstand_lakehouse.definitions
"""

from __future__ import annotations

from dagster import Definitions, MaterializeResult, asset

from pruefstand_lakehouse import bronze, gold, silber
from pruefstand_lakehouse.spark import sitzung


@asset(group_name="bronze", description="Rohdaten der TDMS-Dateien, unverändert (lake.bronze.*)")
def bronze_rohdaten() -> MaterializeResult:
    spark = sitzung()
    neu = bronze.lauf(spark)
    dateien = spark.table("lake.bronze.dateien").count()
    spark.stop()
    return MaterializeResult(metadata={"neue_dateien": neu, "dateien_im_bestand": dateien})


@asset(deps=[bronze_rohdaten], group_name="silber",
       description="Erkannte Versuche und vereinheitlichte Messwerte (lake.silber.*)")
def silber_messwerte() -> MaterializeResult:
    spark = sitzung()
    erkannt = silber.lauf(spark)
    unbekannt = spark.table("lake.silber.versuche").where("software = 'unbekannt'").count()
    spark.stop()
    return MaterializeResult(metadata={"versuche_erkannt": erkannt, "dateien_unbekannt": unbekannt})


@asset(deps=[silber_messwerte], group_name="gold", description="Kennwerte je Versuch (lake.gold.kennwerte)")
def gold_kennwerte() -> MaterializeResult:
    spark = sitzung()
    versuche = gold.lauf(spark)
    spark.stop()
    return MaterializeResult(metadata={"versuche": versuche})


defs = Definitions(assets=[bronze_rohdaten, silber_messwerte, gold_kennwerte])
