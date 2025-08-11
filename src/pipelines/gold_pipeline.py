from pyspark.sql.functions import col, sum, count, month, year, desc
from src.utils.spark_session import get_spark_session

def run_gold_pipeline():
    """
    Lê os dados da camada Silver, cria agregações de negócio
    e as salva na camada Gold.
    """
    spark = get_spark_session("GoldPipeline")
    
    silver_dir = "output/silver"
    gold_dir = "output/gold"

    print("Iniciando a criação das tabelas da camada Gold...")

    sales_df = spark.read.parquet(f"{silver_dir}/olist_sales_unified")

    # 1. Tabela: fct_receita_mensal
    receita_mensal_df = sales_df.groupBy(
        year("order_purchase_timestamp").alias("ano"),
        month("order_purchase_timestamp").alias("mes")
    ).agg(
        sum("payment_value").alias("receita_total"),
        count("order_id").alias("total_pedidos")
    ).orderBy("ano", "mes")

    receita_mensal_df.write.mode("overwrite").parquet(f"{gold_dir}/fct_receita_mensal")
    print("Tabela 'fct_receita_mensal' criada.")

    # 2. Tabela: dim_produtos_mais_vendidos
    produtos_mais_vendidos_df = sales_df.groupBy(
        "product_id", "product_category_name"
    ).agg(
        count("order_id").alias("total_vendas")
    ).orderBy(desc("total_vendas")).limit(20)

    produtos_mais_vendidos_df.write.mode("overwrite").parquet(f"{gold_dir}/dim_produtos_mais_vendidos")
    print("Tabela 'dim_produtos_mais_vendidos' criada.")

    # 3. Tabela: dim_performance_pagamento
    performance_pagamento_df = sales_df.groupBy("payment_type").agg(
        sum("payment_value").alias("valor_total"),
        count("order_id").alias("quantidade_transacoes")
    ).orderBy(desc("valor_total"))

    performance_pagamento_df.write.mode("overwrite").parquet(f"{gold_dir}/dim_performance_pagamento")
    print("Tabela 'dim_performance_pagamento' criada.")
    
    print("Camada Gold concluída com sucesso!")

if __name__ == "__main__":
    run_gold_pipeline()