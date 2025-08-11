from src.pipelines.bronze_pipeline import run_bronze_pipeline
from src.pipelines.silver_pipeline import run_silver_pipeline
from src.pipelines.gold_pipeline import run_gold_pipeline
from src.generate_plots import generate_visualizations

def main():
    print("Iniciando o pipeline completo do Lakehouse Olist...")
    
    # --- Etapa 1: Pipeline de Dados (ETL) ---
    print("\n--- Executando Camada Bronze ---")
    run_bronze_pipeline()
    
    print("\n--- Executando Camada Silver ---")
    run_silver_pipeline()
    
    print("\n--- Executando Camada Gold ---")
    run_gold_pipeline()
    
    print("\nPipeline de dados concluído com sucesso!")

    # --- Etapa 2: Geração de Artefatos (Visualizações) ---
    print("\n--- Gerando Visualizações ---")
    generate_visualizations()
    
    print("\nProcesso completo finalizado com sucesso!")

if __name__ == "__main__":
    main()