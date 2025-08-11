import os
from src.utils.spark_session import get_spark_session

def run_bronze_pipeline():
    """
    Lê os arquivos CSV da pasta 'data' e os salva como Parquet na camada Bronze.
    """
    spark = get_spark_session("BronzePipeline")
    
    data_dir = "data"
    bronze_dir = "output/bronze"

    # Lista todos os arquivos CSV no diretório de dados
    csv_files = [f for f in os.listdir(data_dir) if f.endswith('.csv')]

    print("Iniciando a ingestão para a camada Bronze...")
    for file_name in csv_files:
        csv_path = os.path.join(data_dir, file_name)
        
        # O nome da tabela será o nome do arquivo sem a extensão e o sufixo _dataset
        table_name = file_name.replace('olist_', '').replace('_dataset.csv', '')
        parquet_path = os.path.join(bronze_dir, table_name)
        
        print(f"Processando {file_name} -> {table_name}")
        
        df = spark.read.csv(csv_path, header=True, inferSchema=True)
        
        # Salva em formato Parquet, sobrescrevendo se já existir
        df.write.mode("overwrite").parquet(parquet_path)
        
    print("Camada Bronze concluída com sucesso!")

if __name__ == "__main__":
    run_bronze_pipeline()