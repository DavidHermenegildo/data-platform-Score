# Databricks notebook source
# ************************************  CAJA LOS ANDES  *****************************************************************
#                                            RDV
#   SOLUTION    :   DATA DOMAINS
#   NOTEBOOK    :   RDV_MAIN.py
#   SOURCE      :   RDV
#   TARGET      :   UDV
#   ---------------------------------------------------------------------------------------------------------------------
#   VERSION       TEAM              FECHA           DESCRIPCION
#---------------------------------------------------------------------------------------------------------------------
#   1.0           ARCHITECTURE      10/06/2025      Data ingestion for Caja Los Andes' Lakehouse 224 Data Domains
# ********************************************************************************************************************

# COMMAND ----------

# MAGIC %md
# MAGIC ######IMPORTANDO LIBRERIAS
# MAGIC ---

# COMMAND ----------

import pytz
import re
from delta.tables import *
from datetime import datetime
from pyspark.sql import SparkSession, Row, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, DateType, BooleanType
from pyspark.sql.functions import col, when, year, month, dayofmonth, monotonically_increasing_id, to_date, lpad
print("Librerias importadas correctamente...")

# COMMAND ----------

# MAGIC %md
# MAGIC ######IMPORTANDO SECRETOS
# MAGIC ---

# COMMAND ----------

# MAGIC %run ./getSecret

# COMMAND ----------

# MAGIC %md
# MAGIC ######TABLAS ENTRANTES
# MAGIC ---

# COMMAND ----------

try:
    schema = StructType([
        StructField("SCHEMA_NAME", StringType(), True),
        StructField("TABLE_NAME", StringType(), True),
        StructField("COLUMN_CONTROL", StringType(), True),
        StructField("SQL_WHERE", StringType(), True)
    ])
    df = spark.createDataFrame(TABLE_LIST, schema)
    display(df)
    df.unpersist()
    del df
except Exception as e:
    dbutils.notebook.exit(f"Error: {e}")
    exit(1)

# COMMAND ----------

# MAGIC %md
# MAGIC ######PARAMETROS
# MAGIC ---

# COMMAND ----------

PATH_STORAGE_DATA_RDV = f's3://cla-vir-lh-{AWS_ENV}-{AWS_LAYER_RDV}-224/data/{DATABASE_RDV}'
PATH_STORAGE_DATA_RDV_TABLE = f's3://cla-vir-lh-{AWS_ENV}-{AWS_LAYER_RDV}-224/data/{DATABASE_RDV}/{TABLE_RDV}'
PATH_TABLE_CONTROL = f's3://cla-vir-lh-{AWS_ENV}-{AWS_LAYER_RDV}-224/tabla_control_fl/{DATABASE_RDV}/{TABLE_RDV}'

print(f"PATH_STORAGE_DATA_RDV        : {PATH_STORAGE_DATA_RDV}")
print(f"PATH_STORAGE_DATA_RDV_TABLE  : {PATH_STORAGE_DATA_RDV_TABLE}")
print(f"PATH_TABLE_CONTROL           : {PATH_TABLE_CONTROL}")

# COMMAND ----------

# MAGIC %md
# MAGIC ######TABLA CONTROL
# MAGIC ---

# COMMAND ----------

try:
    # Define schema
    schema = StructType([
        StructField("SCHEMA_NAME", StringType(), True),
        StructField("TABLE_NAME", StringType() , True),
        StructField("COLUMN_CONTROL", StringType(), True),
        StructField("SQL_WHERE", StringType(), True)
    ])

    # Crear datos para tabla de control
    data = [(table_config["SCHEMA_NAME"],
            table_config["TABLE_NAME"],
            table_config["COLUMN_CONTROL"],
            table_config["SQL_WHERE"]
            ) for table_config in TABLE_LIST]

    # Crear DataFrame
    df_tabla_control = spark.createDataFrame(data, schema)
except Exception as e:
    dbutils.notebook.exit(f"Error al crear DataFrame: {str(e)}")
    exit(1)

# COMMAND ----------

table_info = {
    "LAST_UPDATE": [],
    "ROWS_COUNT": []
    }

# COMMAND ----------

# Funcion para agregar columnas a la tabla
def agregar_columna(df: DataFrame, nombre_columna1: dict) -> DataFrame:
    # Validar que la longitud del array coincida con el número de filas del DataFrame
    if len(nombre_columna1["LAST_UPDATE"]) != df.count():
        raise ValueError("La longitud del array debe coincidir con el número de filas del DataFrame.")
    
    # Convertir el array en un DataFrame y agregar un índice único
    df = df.withColumn("id", monotonically_increasing_id())
    
    # Realizar el join para agregar la nueva columna
    for col_key,arr_value in table_info.items():
        if col_key not in df.columns:
            new_column_df = spark.createDataFrame(arr_value, "string").withColumn("id", monotonically_increasing_id())
            df = df.join(new_column_df.withColumnRenamed("value", col_key), on="id", how="inner")
        else:
            print(f"Columna {col_key} ya existe en el DataFrame.")
    df = df.drop("id")
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ######PREPARANDO LAS TABLAS A INGESTAR
# MAGIC ---

# COMMAND ----------

def ingesta_completa(df_tabla_control):
    for row in df_tabla_control.collect():
        tabla = row['TABLE_NAME']
        schema = row['SCHEMA_NAME']
        col_control_name = row['COLUMN_CONTROL']
        query = row['SQL_WHERE']
        
        if col_control_name is not None:
            print(f"\nProcesando tabla: {schema}.{tabla}")
            
            # Leer tabla desde SQL Server con el filtro
            df_load_inicial = spark.read.jdbc(
                url=jdbc_url,
                table=f"({query}) AS filtered_table",
                properties=connection_properties
            )

            # Leer tabla completa desde SQL Server
            load_inicial_count = df_load_inicial.count()
            print(f"Cantidad de registros encontrados en la fuente:{load_inicial_count}")

            # Agregar columnas de partición
            df_particionado = df_load_inicial \
                .withColumn("año", year(col(col_control_name))) \
                .withColumn("mes", month(col(col_control_name))) \
                .withColumn("dia", dayofmonth(col(col_control_name)))
            
            # Escribir la tabla en formato delta con particiones en el s3
            df_particionado.write \
                .format("delta") \
                .mode("append") \
                .partitionBy("año", "mes", "dia") \
                .save(f"{PATH_STORAGE_DATA_RDV}/{tabla}")

            print(f"Datos cargados exitosamente para {tabla} con la consulta: {query}")

            today = datetime.now(pytz.timezone('America/Lima')).strftime("%Y-%m-%d %H:%M:%S")
            table_info['LAST_UPDATE'].append(today)
            print(f"Ultima actualizacion: {today}")
            table_info['ROWS_COUNT'].append(load_inicial_count)
            print(f"Registros cargados: {load_inicial_count}")
            
            # Limpiar memoria
            df_load_inicial.unpersist()
            df_particionado.unpersist()
            del df_load_inicial
            del df_particionado

        else:
            print(f"\nProcesando tabla: {schema}.{tabla}")

            df_load_inicial = spark.read.jdbc(url=jdbc_url, table=f"({query}) AS filtered_table", properties=connection_properties)

            load_inicial_count = df_load_inicial.count()
            print(f"Cantidad de registros encontrados en la fuente: {load_inicial_count}")

            if load_inicial_count > 0:
                # Escribir la tabla en formato delta sin particiones
                df_load_inicial.write \
                    .format("delta") \
                    .mode("append") \
                    .save(f"{PATH_STORAGE_DATA_RDV}/{tabla}")
            
                print(f"Datos cargados exitosamente para {tabla}")
            
            else:
                print(f"No hay datos para cargar en {tabla}")
            
            today = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            table_info['LAST_UPDATE'].append(today)
            print(f"Ultima actualizacion: {today}")
            table_info['ROWS_COUNT'].append(load_inicial_count)
            print(f"Registros cargados: {load_inicial_count}")

            # Limpiar memoria
            df_load_inicial.unpersist()
            del df_load_inicial

# COMMAND ----------

# MAGIC %md
# MAGIC ######INGESTANDO
# MAGIC ---

# COMMAND ----------

try:
    if dbutils.fs.ls(PATH_STORAGE_DATA_RDV_TABLE):
        dbutils.fs.rm(PATH_STORAGE_DATA_RDV_TABLE, recurse=True)
except Exception as e:
    if "java.io.FileNotFoundException" in str(e):
        print("Primera ingesta...")
    else:
        raise e

# COMMAND ----------

print("Iniciando proceso de ingesta...")
ingesta_completa(df_tabla_control)
df_tabla_control = agregar_columna(df_tabla_control, table_info)
df_tabla_control.write.format("delta").mode("append").save(PATH_TABLE_CONTROL)
print("\nProceso completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ######REGISTRO DE INGESTA
# MAGIC ---

# COMMAND ----------

df_tabla_control_rdv = spark.read.option("overwriteSchema", "true").format("delta").load(f"{PATH_TABLE_CONTROL}")
display(df_tabla_control_rdv)
df_tabla_control.unpersist()
del df_tabla_control
