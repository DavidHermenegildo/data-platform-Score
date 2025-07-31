# Databricks notebook source
# MAGIC %md
# MAGIC # PROYECTO: Score Pyme
# MAGIC
# MAGIC **Descripción:**  
# MAGIC CAPA RDV: Ingesta Full Load de la tabla scorepred_basercc procedente del servior 224
# MAGIC
# MAGIC **Autor:** Aydee Zapana | Data Engineer  
# MAGIC **Fecha:** 2025-06-10  
# MAGIC
# MAGIC **Parámetros:**  
# MAGIC - `env` (feature, cert, prod)
# MAGIC
# MAGIC **Fuente:**  
# MAGIC -  BD_MOD.pyme.scorepred_basercc
# MAGIC
# MAGIC **Destino:**  
# MAGIC - s3://cla-vir-lh-{AWS_ENV}-rdv-224/data/BD_MOD/scorepred_basercc
# MAGIC
# MAGIC **Versiones:**
# MAGIC
# MAGIC |    Fecha    |   Responsable  |                             Descripción                            |
# MAGIC |-------------|----------------|--------------------------------------------------------------------|
# MAGIC | 10-06-2025  | Aydee Zapana   | Ingesta Full Load capa RDV de la tabla scorepred_basercc           |
# MAGIC | 01-07-2025  | Aydee Zapana   | Se cambió el nombre de la tabla fuente a scorepred_basercc_202505                 |
# MAGIC

# COMMAND ----------

# MAGIC %run ./getSecret

# COMMAND ----------

LIMIT = 150 if AWS_ENV != "prod" else None

# COMMAND ----------

# MAGIC %md
# MAGIC ###DECLARACION DE VARIABLES
# MAGIC ---

# COMMAND ----------

DATABASE_RDV        = "BD_MOD"
TABLE_RDV           = "scorepred_basercc_202505"
SCHEMA_RDV          = "pyme"
COLUMN_CONTROL_RDV  = "ClasificacionScore"

# COMMAND ----------

TABLE_LIST = [
    {
        "SCHEMA_NAME": SCHEMA_RDV,
        "TABLE_NAME": TABLE_RDV,
        "COLUMN_CONTROL": None,
        "SQL_WHERE": f"""
            SELECT TOP {LIMIT} *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'E'
           
        """ if LIMIT else f"""
        SELECT  *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'E'
        """
    },
    {
        "SCHEMA_NAME": SCHEMA_RDV,
        "TABLE_NAME": TABLE_RDV,
        "COLUMN_CONTROL": None,
        "SQL_WHERE": f"""
            SELECT TOP {LIMIT} *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'D'
           
        """ if LIMIT else f"""
        SELECT  *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'D'
           
        """
    },
    {
        "SCHEMA_NAME": SCHEMA_RDV,
        "TABLE_NAME": TABLE_RDV,
        "COLUMN_CONTROL": None,
        "SQL_WHERE": f"""
            SELECT TOP {LIMIT} *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'C'
           
        """ if LIMIT else f"""
        SELECT  *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'C'
        """
    },
    {
        "SCHEMA_NAME": SCHEMA_RDV,
        "TABLE_NAME": TABLE_RDV,
        "COLUMN_CONTROL": None,
        "SQL_WHERE": f"""
            SELECT TOP {LIMIT} *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'B'
           
        """ if LIMIT else f"""
        SELECT  *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'B'
           
        """
    },
    {
        "SCHEMA_NAME": SCHEMA_RDV,
        "TABLE_NAME": TABLE_RDV,
        "COLUMN_CONTROL": None,
        "SQL_WHERE": f"""
            SELECT TOP {LIMIT} *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'AAA'
           
        """ if LIMIT else f"""
        SELECT  *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'AAA'
        """
    },
    {
        "SCHEMA_NAME": SCHEMA_RDV,
        "TABLE_NAME": TABLE_RDV,
        "COLUMN_CONTROL": None,
        "SQL_WHERE": f"""
            SELECT TOP {LIMIT} *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'AA'
           
        """ if LIMIT else f"""
        SELECT  *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'AA'
           
        """
    },
    {
        "SCHEMA_NAME": SCHEMA_RDV,
        "TABLE_NAME": TABLE_RDV,
        "COLUMN_CONTROL": None,
        "SQL_WHERE": f"""
            SELECT TOP {LIMIT} *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'A'
           
        """ if LIMIT else f"""
        SELECT  *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} = 'A'
        """
    },
    {
        "SCHEMA_NAME": SCHEMA_RDV,
        "TABLE_NAME": TABLE_RDV,
        "COLUMN_CONTROL": None,
        "SQL_WHERE": f"""
            SELECT TOP {LIMIT} *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} != 'E' AND {COLUMN_CONTROL_RDV} != 'D' AND {COLUMN_CONTROL_RDV} != 'C' AND {COLUMN_CONTROL_RDV} != 'B' AND {COLUMN_CONTROL_RDV} != 'AAA' AND {COLUMN_CONTROL_RDV} != 'AA' AND {COLUMN_CONTROL_RDV} != 'A'
           
        """ if LIMIT else f"""
        SELECT  *
            FROM {SCHEMA_RDV}.{TABLE_RDV}
            WHERE {COLUMN_CONTROL_RDV} != 'E' AND {COLUMN_CONTROL_RDV} != 'D' AND {COLUMN_CONTROL_RDV} != 'C' AND {COLUMN_CONTROL_RDV} != 'B' AND {COLUMN_CONTROL_RDV} != 'AAA' AND {COLUMN_CONTROL_RDV} != 'AA' AND {COLUMN_CONTROL_RDV} != 'A'
        """
    }

]

# COMMAND ----------

# MAGIC %md
# MAGIC ###MAIN
# MAGIC ---

# COMMAND ----------

# MAGIC %run ./RDV_MAIN
# MAGIC
