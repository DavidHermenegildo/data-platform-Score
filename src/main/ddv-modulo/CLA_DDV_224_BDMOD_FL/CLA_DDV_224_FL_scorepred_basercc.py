# Databricks notebook source
# MAGIC %md
# MAGIC # PROYECTO: Score Pyme
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Ingesta Full Load de la tabla scorepred_basercc en la capa DDV
# MAGIC
# MAGIC **Autor:** Aydee Zapana | Data Engineer  
# MAGIC **Fecha:** 2025-06-10  
# MAGIC
# MAGIC **Parámetros:**  
# MAGIC - `env` (feature, cert, prod)
# MAGIC
# MAGIC **Fuente:**  
# MAGIC - s3://cla-vir-lh-{AWS_ENV}-rdv-224/data/BD_MOD/scorepred_basercc_202505
# MAGIC
# MAGIC **Destino:**  
# MAGIC - ddv_maestras_feature.mae_scores.cross_scorepyme
# MAGIC
# MAGIC **Versiones:**
# MAGIC
# MAGIC |    Fecha    |   Responsable  |                             Descripción                            |
# MAGIC |-------------|----------------|--------------------------------------------------------------------|
# MAGIC | 10-06-2025  | Aydee Zapana   | Ingesta Full Load capa DDV tabla scorepred_basercc                 |
# MAGIC | 01-07-2025  | Aydee Zapana   | Se cambió el nombre de la tabla fuente a scorepred_basercc_202505                 |

# COMMAND ----------

DATABASE_RDV    = "BD_MOD"
TABLE_NAME_RDV  = "scorepred_basercc_202505"
CATALOG_DDV     = "maestras"
SCHEMA_DDV      = "scores"
TABLE_NAME_DDV  = "cross_scorepyme"

# COMMAND ----------

# MAGIC %md
# MAGIC ###EXTERNAL LOCATION
# MAGIC ---

# COMMAND ----------

# MAGIC %run ./CLA_DDV_224_external_location

# COMMAND ----------

# MAGIC %md
# MAGIC ###SECRET
# MAGIC ---

# COMMAND ----------

# MAGIC %run ../getSecret

# COMMAND ----------

# MAGIC %md
# MAGIC ###IMPORTING LIBRARIES
# MAGIC ---

# COMMAND ----------

import re
from pyspark.sql.functions import *
from delta.tables import *
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC ###PARAMETERS
# MAGIC ---

# COMMAND ----------

DBX_CATALOG = f'{AWS_LAYER_DDV}_{CATALOG_DDV}_{AWS_ENV}'
DBX_SCHEMA =f'mae_{SCHEMA_DDV}'

PATH_STORAGE_DATA_RDV = f's3://cla-vir-lh-{AWS_ENV}-{AWS_LAYER_RDV}-224/data/{DATABASE_RDV}'
     
print(f"DATABRICKS CATALOG           : {DBX_CATALOG}")
print(f"DATABRICKS SCHEMA            : {DBX_SCHEMA}")
print(f"PATH_STORAGE_DATA_RDV        : {PATH_STORAGE_DATA_RDV}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###SCHEMA CREATION
# MAGIC ---

# COMMAND ----------

spark.sql(f"CREATE DATABASE IF NOT EXISTS {DBX_CATALOG}.{DBX_SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###CLEAN
# MAGIC ---

# COMMAND ----------

def clean_dataframe(df):
   
    def clean_column_name(col_name):
        col_name = col_name.replace("ñ", "ni").replace("Ñ", "NI").replace("á", "a").replace("é", "e").replace("í", "i").replace("ó", "o").replace("ú", "u").replace("Á", "A").replace("É", "E").replace("Í", "I").replace("Ó", "O").replace("Ú", "U")
        col_name = re.sub(r'[^a-zA-Z0-9_]', '_', col_name)
        return col_name
    
    for old_col in df.columns:
        new_col = clean_column_name(old_col)
        df = df.withColumnRenamed(old_col, new_col)

    string_columns = [field.name for field in df.schema.fields if field.dataType.simpleString() == "string"]
    
    for col_name in string_columns:
        df = df.withColumn(col_name, trim(col(col_name)))

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ###VACUUM
# MAGIC ---

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {DBX_CATALOG}.{DBX_SCHEMA}.{TABLE_NAME_DDV}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###MAIN
# MAGIC ---

# COMMAND ----------

print(f"\nProcesando tabla: {TABLE_NAME_DDV}")

df_preprocesamiento = (spark.read.format("delta")
                    .load(f"{PATH_STORAGE_DATA_RDV}/{TABLE_NAME_RDV}/")
                    .dropDuplicates())

df_preprocesamiento = df_preprocesamiento.withColumn("nCodSBS", col("nCodSBS").cast("int"))

df_preprocesado= clean_dataframe(df_preprocesamiento)

df_preprocesado.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable(f'{DBX_CATALOG}.{DBX_SCHEMA}.{TABLE_NAME_DDV}')

print(f"Cantidad de registros procesados: {df_preprocesado.count()}")

print(f"Tabla procesada exitosamente: {DBX_CATALOG}.{DBX_SCHEMA}.{TABLE_NAME_DDV}")

df_preprocesamiento.unpersist()
del df_preprocesamiento
df_preprocesado.unpersist()
del df_preprocesado
