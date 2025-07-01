# Databricks notebook source
# ************************************  Caja Los Andes  ***************************************************************
#   SOLUCION    :   Variables de entorno
#   NOMBRE      :   getSecret.py
#   FUENTE      :   226
#   DESTINO     :   Capa RDV
#   -------------------------------------------------------------------------------------------------------------------
#   VERSION   DESARROLLADOR            FECHA         DESCRIPCION
#   --------------------------------------------------------------------------------------------------------------------
#   1.0       yo       01/10/2024    Obtener secretos de AWS Secret Manager
# **********************************************************************************************************************

import json
import boto3
from botocore.exceptions import ClientError

AWS_HOST = '10.5.5.224'
AWS_PORT = '1433'
AWS_USER = 'uDatabricks'
AWS_PASS = 'D4t4br1k52025'
AWS_DB_MOD = 'BD_MOD'
AWS_ENV = 'feature'
AWS_LAYER_RDV = 'rdv'
AWS_LAYER_UDV = 'udv'
AWS_LAYER_DDV = 'ddv'


# COMMAND ----------

jdbc_url = f"jdbc:sqlserver://{AWS_HOST}:{AWS_PORT};database={AWS_DB_MOD}"
connection_properties = {
    "user": AWS_USER,
    "password": AWS_PASS,
    "encrypt": "false",
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}

# COMMAND ----------

#DATABASE_RDV        = "BD_MOD"
#TABLE_RDV           = "scorepred_basercc"
#SCHEMA_RDV          = "pyme"
#COLUMN_CONTROL_RDV  = "ClasificacionScore"

# COMMAND ----------

database_rdv = "BD_MOD"
table_rdv = "scorepred_basercc"
schema_rdv = "pyme"

query = f"SELECT TOP 1 * FROM {schema_rdv}.{table_rdv}"

df = spark.read.jdbc(url=jdbc_url, table=f"({query}) as tmp", properties=connection_properties)

display(df)
