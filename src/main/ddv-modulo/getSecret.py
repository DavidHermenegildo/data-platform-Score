# Databricks notebook source
# ************************************  Caja Los Andes  **********************************************************
#   SOLUCION    :   Variables de entorno
#   NOMBRE      :   getSecret.py
#   FUENTE      :   224
#   DESTINO     :   Capa RDV
#-----------------------------------------------------------------------------------------------------------------
#   VERSION             DESARROLLADOR               FECHA                          DESCRIPCION
#  ---------------------------------------------------------------------------------------------------------------
#     1.0                Arquitectura              11/06/2025        Obtener secretos de AWS Secret Manager
# ****************************************************************************************************************

import json
import boto3
from botocore.exceptions import ClientError

class Secrets:
    def __init__(self, secret_name: str, region_name: str, aws_env: str = None, aws_layer_rdv: str = None, aws_layer_udv: str = None, aws_layer_ddv: str = None) -> None:
        self.__secret_name = secret_name
        self.__aws_env = aws_env
        self.__aws_layer_rdv = aws_layer_rdv
        self.__aws_layer_udv = aws_layer_udv
        self.__aws_layer_ddv = aws_layer_ddv
        self.__client = boto3.session.Session().client(
            service_name='secretsmanager',
            region_name=region_name
        )
        self.__secrets = self.__get_secret()

    def __get_secret(self) -> dict:
        try:
            response = self.__client.get_secret_value(SecretId=self.__secret_name)
            return json.loads(response['SecretString'])
        except ClientError as e:
            raise RuntimeError(f"Error retrieving secret: {str(e)}")

    @property
    def AWS_HOST(self):
        return self.__secrets.get("HOST")

    @property
    def AWS_PORT(self):
        return self.__secrets.get("PORT")

    @property
    def AWS_USER(self):
        return self.__secrets.get("USER")

    @property
    def AWS_PASS(self):
        return self.__secrets.get("PASS")

    @property
    def AWS_DB_MOD(self):
        return self.__secrets.get("DB_MOD")
       
    @property
    def AWS_ENV(self):
        return self.__aws_env
    
    @property
    def AWS_LAYER_RDV(self):
        return self.__aws_layer_rdv
    
    @property
    def AWS_LAYER_UDV(self):
        return self.__aws_layer_udv

    @property
    def AWS_LAYER_DDV(self):
        return self.__aws_layer_ddv

    @property
    def JDBC_URL(self):
        return f"jdbc:sqlserver://{self.AWS_HOST}:{self.AWS_PORT};database={self.AWS_DB_MOD}"
    
    @property
    def CONNECTION_PROPERTIES(self):
        return {
            "user": self.AWS_USER,
            "password": self.AWS_PASS,
            "encrypt": "false",
            "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
        }

# Obtener valores de los widgets
secret_name = dbutils.widgets.get("SECRET_MANAGER_NAME")
region_name = dbutils.widgets.get("SECRET_MANAGER_REGION")
aws_env = dbutils.widgets.get("AWS_ENV")
aws_layer_rdv = dbutils.widgets.get("AWS_LAYER_RDV")
aws_layer_udv = dbutils.widgets.get("AWS_LAYER_UDV")
aws_layer_ddv = dbutils.widgets.get("AWS_LAYER_DDV")
print(f"El valor de AWS_ENV es: {aws_env}")
print(f"El valor de AWS_LAYER_RDV es: {aws_layer_rdv}")
print(f"El valor de AWS_LAYER_UDV es: {aws_layer_udv}")
print(f"El valor de AWS_LAYER_DDV es: {aws_layer_ddv}")

secretos = Secrets(secret_name=secret_name, region_name=region_name, aws_env=aws_env, aws_layer_rdv=aws_layer_rdv, aws_layer_udv=aws_layer_udv, aws_layer_ddv=aws_layer_ddv)

AWS_HOST = secretos.AWS_HOST
AWS_PORT = secretos.AWS_PORT
AWS_USER = secretos.AWS_USER
AWS_PASS = secretos.AWS_PASS
AWS_DB_MOD = secretos.AWS_DB_MOD
jdbc_url = secretos.JDBC_URL
connection_properties = secretos.CONNECTION_PROPERTIES
AWS_ENV = secretos.AWS_ENV
AWS_LAYER_RDV = secretos.AWS_LAYER_RDV
AWS_LAYER_UDV = secretos.AWS_LAYER_UDV
AWS_LAYER_DDV = secretos.AWS_LAYER_DDV

print(f"El valor de AWS_DB_MOD es: {AWS_DB_MOD}")
