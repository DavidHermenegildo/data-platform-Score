# Databricks notebook source
# MAGIC %md
# MAGIC #External Location
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC #####Parameters for Secrets Manager

# COMMAND ----------

# MAGIC %run ../getSecret

# COMMAND ----------

# MAGIC %md
# MAGIC #####Parameters for Storage Credential

# COMMAND ----------

STORAGE_CREDENTIAL  = f"cla-aws-dtbk-ws-{AWS_ENV}"
USER_ACCOUNT        = "databricks-cla@cajalosandes.pe"

# COMMAND ----------

# MAGIC %md
# MAGIC #####Assume the role to create storage locations

# COMMAND ----------

# MAGIC %md
# MAGIC 1. Otorgar el privilegio CREATE EXTERNAL LOCATION en el metastore:

# COMMAND ----------

spark.sql(f"""
GRANT CREATE EXTERNAL LOCATION ON METASTORE TO `{USER_ACCOUNT}`;
""")

# COMMAND ----------

# MAGIC %md
# MAGIC 2. Otorgar el privilegio CREATE EXTERNAL LOCATION en la credencial de almacenamiento:

# COMMAND ----------

spark.sql(f"""
GRANT CREATE EXTERNAL LOCATION ON STORAGE CREDENTIAL `{STORAGE_CREDENTIAL}` TO `{USER_ACCOUNT}`;
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Creating storage locations & catalog

# COMMAND ----------

# MAGIC %md
# MAGIC Parameters

# COMMAND ----------

S3_CATALOGS_NAME = {
    "224":{
        f"maestras",
    }
}

BUCKET_NAME_LIST = {
    "224":f"cla-vir-lh-{AWS_ENV}-{AWS_LAYER_DDV}-224",
}

# COMMAND ----------

# MAGIC %md
# MAGIC Architect

# COMMAND ----------

data = []

for key, value in BUCKET_NAME_LIST.items():
    if key == "224":
        for key2, value2_set in S3_CATALOGS_NAME.items():
            if key2 == "224":
                for value2 in value2_set:
                    data.append((key, value, value + "_" + value2+"_"+AWS_ENV, value2, "s3://" + value + "/data/" + value2,"ddv_"+value2+"_"+AWS_ENV))

schema = ["Source", "Bucket", "External location name", "Base de datos", "URI S3","Nombre catalogo"]

EXTERNAL_LOCATIONS = spark.createDataFrame(data, schema)
display(EXTERNAL_LOCATIONS)

# COMMAND ----------

# MAGIC %md
# MAGIC Creating external location

# COMMAND ----------

for row in EXTERNAL_LOCATIONS.collect():
    bucket = row['Bucket']
    external_location_name = row['External location name']
    database = row['Base de datos']
    uri_s3 = row['URI S3']
    spark.sql(f"""
    CREATE EXTERNAL LOCATION IF NOT EXISTS `{external_location_name}`
    URL '{uri_s3}'
    WITH (STORAGE CREDENTIAL `{STORAGE_CREDENTIAL}`)
    COMMENT 'External location para la capa {AWS_LAYER_DDV} en el ambiente {AWS_ENV}';
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Crear Catalog
# MAGIC

# COMMAND ----------

for row in EXTERNAL_LOCATIONS.collect():
    nombre_catalogo = row['Nombre catalogo']
    path_s3 = row['URI S3']
    spark.sql(f"""
        CREATE CATALOG IF NOT EXISTS {nombre_catalogo}
        MANAGED LOCATION '{path_s3}'
        COMMENT 'Catálogo principal para el source RCC en la capa {AWS_LAYER_DDV} en el ambiente {AWS_ENV}';
    """)
 
