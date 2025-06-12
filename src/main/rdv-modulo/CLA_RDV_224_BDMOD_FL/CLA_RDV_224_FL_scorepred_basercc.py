# Databricks notebook source
# ************************************  CAJA LOS ANDES  **************************************************************
#                                            UDV
#   SOLUTION    :   DATA DOMAINS
#   SOURCE      :   226
#   TARGET      :   RDV
#---------------------------------------------------------------------------------------------------------------------
#   VERSION             TEAM                   FECHA                            DESCRIPCION
#---------------------------------------------------------------------------------------------------------------------
#     1.0           ARCHITECTURE            11/06/2025         Creating Tables for Caja Los Andes' Lakehouse 224 
#*********************************************************************************************************************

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
TABLE_RDV           = "scorepred_basercc"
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
