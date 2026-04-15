from pathlib import Path

import duckdb
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import DoubleType, IntegerType, StringType


LANDING_PATH = Path("landing_zone")
FORMATTED_DB_PATH = "formatted_zone/bda_project1.db"


def setup_formatted_zone():
    Path("formatted_zone").mkdir(parents=True, exist_ok=True)


def latest_dataset_path(folder: str, prefix: str):
    files = sorted((LANDING_PATH / folder).glob(f"{prefix}_*.parquet"))
    if not files:
        raise FileNotFoundError(f"No s'ha trobat cap fitxer per a {folder}/{prefix}.")
    return str(files[-1])


def build_spark():
    return (
        SparkSession.builder.master("local[*]")
        .appName("BDA_Project1_FormattedZone_DuckDB")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def process_and_load_to_duckdb(dataset_name, df_formatted):
    pandas_df = df_formatted.toPandas()
    con = duckdb.connect(FORMATTED_DB_PATH)
    table_name = f"formatted_{dataset_name}"
    con.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM pandas_df")
    count = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    con.close()
    print(f"Taula relacional '{table_name}' creada a DuckDB amb {count} registres.")


def format_idealista(spark):
    path = latest_dataset_path("idealista_ofertes", "idealista")
    df = spark.read.parquet(path)
    df_formatted = df.select(
        col("id").cast(IntegerType()).alias("id_oferta"),
        col("price").cast(DoubleType()).alias("preu"),
        col("sq_m_built").cast(DoubleType()).alias("superficie_m2"),
        col("year_built").cast(DoubleType()).alias("any_construccio"),
        col("neighborhood").cast(StringType()).alias("nom_barri"),
        col("floor").cast(IntegerType()).alias("pis"),
        col("n_bedrooms").cast(IntegerType()).alias("nombre_dormitoris"),
        col("bathrooms").cast(IntegerType()).alias("nombre_banys"),
    )
    process_and_load_to_duckdb("idealista", df_formatted)


def format_accidents(spark):
    path = latest_dataset_path("accidents_guardia_urbana", "accidents")
    df = spark.read.parquet(path)
    df_formatted = df.select(
        col("_id").cast(StringType()).alias("id_expedient"),
        col("Nom_districte").cast(StringType()).alias("nom_districte"),
        col("Codi_barri").cast(IntegerType()).alias("id_barri"),
        col("Nom_barri").cast(StringType()).alias("nom_barri"),
        col("Descripcio_dia_setmana").cast(StringType()).alias("dia_setmana"),
        col("Descripcio_torn").cast(StringType()).alias("torn"),
    )
    process_and_load_to_duckdb("accidents", df_formatted)


def format_cens(spark):
    path = latest_dataset_path("cens_locals", "cens")
    df = spark.read.parquet(path)
    df_formatted = df.select(
        col("Codi_Principal_Activitat").cast(IntegerType()).alias("id_activitat"),
        col("Nom_Sector_Activitat").cast(StringType()).alias("sector"),
        col("Nom_Grup_Activitat").cast(StringType()).alias("grup"),
        col("Nom_Activitat").cast(StringType()).alias("nom"),
        col("Codi_Barri").cast(IntegerType()).alias("id_barri"),
        col("Nom_Barri").cast(StringType()).alias("nom_barri"),
    )
    process_and_load_to_duckdb("cens_locals", df_formatted)


if __name__ == "__main__":
    setup_formatted_zone()
    spark = build_spark()
    try:
        format_idealista(spark)
        format_accidents(spark)
        format_cens(spark)
        print(f"\nProces finalitzat. La base de dades relacional esta a: {FORMATTED_DB_PATH}")
    finally:
        spark.stop()
