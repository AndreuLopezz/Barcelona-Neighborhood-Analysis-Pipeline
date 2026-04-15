from pathlib import Path

import duckdb
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


FORMATTED_DB_PATH = "formatted_zone/bda_project1.db"
TRUSTED_DB_PATH = "trusted_zone/bda_project1_trusted.db"
TRUSTED_TMP_PATH = Path("trusted_zone") / "_spark_input"


def setup_trusted_zone():
    Path("trusted_zone").mkdir(parents=True, exist_ok=True)
    TRUSTED_TMP_PATH.mkdir(parents=True, exist_ok=True)


def build_spark():
    return (
        SparkSession.builder.master("local[*]")
        .appName("TrustedZone")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def export_table_to_parquet(table_name):
    output_path = TRUSTED_TMP_PATH / f"{table_name}.parquet"
    con = duckdb.connect(FORMATTED_DB_PATH)
    con.execute(f"COPY {table_name} TO '{output_path.as_posix()}' (FORMAT PARQUET)")
    con.close()
    return str(output_path)


def load_table(spark, table_name):
    parquet_path = export_table_to_parquet(table_name)
    return spark.read.parquet(parquet_path)


def save_table(df, table_name):
    pandas_df = df.toPandas()
    con = duckdb.connect(TRUSTED_DB_PATH)
    con.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM pandas_df")
    con.close()


def clean_idealista(df):
    return df.filter(
        (col("preu") > 0)
        & (col("superficie_m2") > 0)
        & (col("nombre_dormitoris") >= 0)
        & (col("nombre_banys") >= 0)
    ).dropDuplicates()


def clean_accidents(df):
    return df.filter(col("nom_barri").isNotNull()).dropDuplicates()


def clean_cens(df):
    return df.filter(col("nom_barri").isNotNull()).dropDuplicates()


if __name__ == "__main__":
    setup_trusted_zone()
    spark = build_spark()
    try:
        df_i = clean_idealista(load_table(spark, "formatted_idealista"))
        df_a = clean_accidents(load_table(spark, "formatted_accidents"))
        df_c = clean_cens(load_table(spark, "formatted_cens_locals"))

        save_table(df_i, "trusted_idealista")
        save_table(df_a, "trusted_accidents")
        save_table(df_c, "trusted_cens_locals")

        print("Trusted Zone completada")
    finally:
        spark.stop()
