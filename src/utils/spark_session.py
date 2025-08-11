from pyspark.sql import SparkSession

def get_spark_session(app_name="OlistLakehouse"):
    """
    Cria e retorna uma SparkSession.
    """
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.caseSensitive", "true") \
        .getOrCreate()