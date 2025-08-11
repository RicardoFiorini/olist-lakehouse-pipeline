from pyspark.sql.functions import col, to_timestamp, datediff, substring
from src.utils.spark_session import get_spark_session

def run_silver_pipeline():
    """
    Lê os dados da camada Bronze, realiza limpezas, joins e enriquecimentos,
    e salva o resultado na camada Silver.
    """
    spark = get_spark_session("SilverPipeline")
    
    bronze_dir = "output/bronze"
    silver_dir = "output/silver"
    
    print("Iniciando a transformação para a camada Silver...")
    
    # Carregar as tabelas principais da camada Bronze
    orders_df = spark.read.parquet(f"{bronze_dir}/orders")
    customers_df = spark.read.parquet(f"{bronze_dir}/customers")
    order_items_df = spark.read.parquet(f"{bronze_dir}/order_items")
    order_payments_df = spark.read.parquet(f"{bronze_dir}/order_payments")
    products_df = spark.read.parquet(f"{bronze_dir}/products")

    # 1. Joins para unificar as tabelas
    df = orders_df \
        .join(customers_df, "customer_id") \
        .join(order_items_df, "order_id") \
        .join(order_payments_df, "order_id") \
        .join(products_df, "product_id")

    # 2. Limpeza e Conversão de Tipos
    # Convertendo colunas de data de string para timestamp
    date_columns = [
        "order_purchase_timestamp", "order_approved_at", 
        "order_delivered_carrier_date", "order_delivered_customer_date", 
        "order_estimated_delivery_date"
    ]
    for date_col in date_columns:
        df = df.withColumn(date_col, to_timestamp(col(date_col)))

    # 3. Enriquecimento de Dados (Novas Colunas)
    df = df.withColumn(
        "tempo_entrega_dias", 
        datediff(col("order_delivered_customer_date"), col("order_purchase_timestamp"))
    )
    df = df.withColumn(
        "estado_cliente", 
        col("customer_state")
    )

    # Selecionar e renomear colunas para maior clareza
    final_df = df.select(
        "order_id",
        "customer_id",
        "customer_unique_id",
        "estado_cliente",
        "customer_city",
        "order_status",
        "order_purchase_timestamp",
        "tempo_entrega_dias",
        "order_item_id",
        "product_id",
        "product_category_name",
        "price",
        "freight_value",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value"
    )

    # Salvar a tabela unificada e enriquecida na camada Silver
    final_df.write.mode("overwrite").parquet(f"{silver_dir}/olist_sales_unified")
    
    print("Camada Silver concluída com sucesso!")

if __name__ == "__main__":
    run_silver_pipeline()