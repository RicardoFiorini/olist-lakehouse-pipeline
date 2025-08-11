# explore.py
from src.utils.spark_session import get_spark_session

spark = get_spark_session("ExploreGold")

print("Lendo a tabela de receita mensal da camada Gold:")
receita_df = spark.read.parquet("output/gold/fct_receita_mensal")
receita_df.show()

print("\nLendo a tabela de produtos mais vendidos da camada Gold:")
produtos_df = spark.read.parquet("output/gold/dim_produtos_mais_vendidos")
produtos_df.show()