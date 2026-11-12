"""Spark-Sitzung mit lokalem Iceberg-Katalog.

Der Katalog "lake" liegt als Ordner unter data/warehouse (Hadoop-Katalog). In einer
echten Umgebung wäre das ein Speicherkonto (z. B. Azure Data Lake Storage) und ein
Katalogdienst. Am Code der Pipeline ändert sich dadurch nichts, nur an dieser Datei.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

WAREHOUSE = Path("data/warehouse").absolute()
ICEBERG = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"


def sitzung(name: str = "pruefstand-lakehouse") -> SparkSession:
    spark = (
        SparkSession.builder.appName(name)
        .master("local[*]")
        .config("spark.jars.packages", ICEBERG)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", str(WAREHOUSE))
        .config("spark.driver.memory", "2g")
        # Icebergs beschleunigter Parquet-Leser (Arrow) brachte OpenJDK 17.0.21 unter WSL bei
        # Abfragen mit Gruppierung zum Absturz (SIGSEGV, 11.11.2026). Der zeilenweise Leser
        # ist langsamer, für die Datenmengen dieses Projekts aber ohne Belang.
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    # Der Hadoop-Katalog warnt mit langem Stacktrace, wenn eine Tabelle beim ersten Lauf noch fehlt
    spark.sparkContext.setLogLevel("ERROR")
    return spark
