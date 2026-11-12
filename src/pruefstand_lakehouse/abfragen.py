"""Ein paar Abfragen zum Ansehen des Lakes.

Zeigt die Kennwerte, die nicht erkannten Dateien und die Snapshots von Bronze. Jeder
Bronze-Lauf mit neuen Dateien erzeugt einen Snapshot. Mit VERSION AS OF lässt sich der
Bestand zu einem früheren Stand abfragen (Zeitreise).
"""

from __future__ import annotations

from pruefstand_lakehouse.spark import sitzung


def main() -> None:
    spark = sitzung()

    print("Kennwerte je Prüfstand (Gold)")
    spark.sql("""
        SELECT pruefstand, software, count(*) AS versuche, sum(zyklen) AS zyklen_gesamt,
               round(max(lastamplitude_n)) AS max_amplitude_n
        FROM lake.gold.kennwerte GROUP BY pruefstand, software ORDER BY pruefstand
    """).show()

    print("Nicht erkannte Dateien (Silber)")
    spark.sql("SELECT datei, ordner FROM lake.silber.versuche WHERE software = 'unbekannt'").show()

    print("Snapshots von bronze.dateien")
    snapshots = spark.sql("""
        SELECT snapshot_id, committed_at, operation, summary['added-records'] AS neue_zeilen,
               summary['total-records'] AS zeilen_gesamt
        FROM lake.bronze.dateien.snapshots ORDER BY committed_at
    """)
    snapshots.show(truncate=False)

    erster = snapshots.first()
    if erster is not None:
        n = spark.sql(f"SELECT count(*) AS n FROM lake.bronze.dateien VERSION AS OF {erster.snapshot_id}").first().n
        print(f"Zeitreise: Beim ersten Snapshot standen {n} Dateien im Bestand, "
              f"heute sind es {spark.table('lake.bronze.dateien').count()}.")
    spark.stop()


if __name__ == "__main__":
    main()
