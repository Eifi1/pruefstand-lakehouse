"""Die ganze Kette in einer Spark-Sitzung: Bronze, Silber, Gold.

Silber und Gold laufen nur, wenn Bronze neue Dateien gefunden hat oder --alles gesetzt ist.
"""

from __future__ import annotations

import argparse

from pruefstand_lakehouse import bronze, gold, silber
from pruefstand_lakehouse.spark import sitzung


def main() -> None:
    ap = argparse.ArgumentParser(description="Bronze, Silber und Gold nacheinander ausführen.")
    ap.add_argument("--alles", action="store_true", help="Silber und Gold auch ohne neue Dateien neu berechnen")
    a = ap.parse_args()

    spark = sitzung()
    neu = bronze.lauf(spark)
    if neu or a.alles:
        silber.lauf(spark)
        gold.lauf(spark)
    spark.stop()


if __name__ == "__main__":
    main()
