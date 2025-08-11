import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import os
from src.utils.spark_session import get_spark_session

def generate_visualizations():
    """
    Lê os dados da camada Gold e gera visualizações, salvando-as como imagens.
    """
    spark = get_spark_session("GeneratePlots")
    
    gold_dir = "output/gold"
    plots_dir = "output/plots"

    # Criar o diretório de plots se ele não existir
    if not os.path.exists(plots_dir):
        os.makedirs(plots_dir)

    print("Gerando visualizações a partir da camada Gold...")

    # --- Gráfico 1: Receita Mensal (Gráfico de Linha) ---
    print("Gerando gráfico de Receita Mensal...")
    receita_mensal_spark = spark.read.parquet(f"{gold_dir}/fct_receita_mensal")
    
    # É necessário converter o DataFrame do Spark para Pandas para usar Matplotlib/Seaborn
    receita_mensal_pd = receita_mensal_spark.orderBy("ano", "mes").toPandas()

    # Criar uma coluna de data para o eixo X
    receita_mensal_pd['data'] = pd.to_datetime(receita_mensal_pd['ano'].astype(str) + '-' + receita_mensal_pd['mes'].astype(str))

    plt.figure(figsize=(15, 7))
    sns.set_theme(style="whitegrid")
    ax = sns.lineplot(x='data', y='receita_total', data=receita_mensal_pd, marker='o', color='b')
    ax.set_title('Receita Mensal (2016-2018)', fontsize=16)
    ax.set_xlabel('Mês', fontsize=12)
    ax.set_ylabel('Receita (em milhões de R$)', fontsize=12)
    plt.xticks(rotation=45)
    plt.tight_layout()
    plt.savefig(f"{plots_dir}/receita_mensal.png")
    print(f"Gráfico salvo em {plots_dir}/receita_mensal.png")
    plt.close()

    # --- Gráfico 2: Top 10 Categorias Mais Vendidas (Gráfico de Barras) ---
    print("Gerando gráfico de Top 10 Categorias...")
    # Para este gráfico, precisamos de uma nova agregação a partir da camada Silver
    silver_df = spark.read.parquet("output/silver/olist_sales_unified")

    top_categorias_spark = silver_df.groupBy("product_category_name") \
                                    .count() \
                                    .orderBy("count", ascending=False) \
                                    .limit(10)
    
    top_categorias_pd = top_categorias_spark.toPandas()

    plt.figure(figsize=(15, 8))
    ax = sns.barplot(x='count', y='product_category_name', data=top_categorias_pd, palette='viridis', hue='product_category_name', legend=False)
    ax.set_title('Top 10 Categorias de Produtos Mais Vendidas', fontsize=16)
    ax.set_xlabel('Total de Vendas', fontsize=12)
    ax.set_ylabel('Categoria do Produto', fontsize=12)
    plt.tight_layout()
    plt.savefig(f"{plots_dir}/top_10_categorias.png")
    print(f"Gráfico salvo em {plots_dir}/top_10_categorias.png")
    plt.close()
    
    print("Visualizações geradas com sucesso!")

if __name__ == "__main__":
    generate_visualizations()