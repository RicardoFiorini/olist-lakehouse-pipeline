# Projeto Lakehouse: Análise de Vendas do E-commerce Olist

Este projeto implementa um pipeline de dados completo para processar e analisar o dataset público da Olist, simulando um ambiente real de engenharia de dados. O pipeline é construído utilizando Python, PySpark e a arquitetura Medalhão (Bronze, Silver, Gold).

## Arquitetura Medalhão

O projeto segue a arquitetura Medalhão para garantir a qualidade e a governança dos dados em diferentes estágios:

- **Camada Bronze:** Contém os dados brutos, ingeridos dos arquivos CSV originais sem modificação, armazenados em formato Parquet para otimização de I/O.
- **Camada Silver:** Contém dados limpos, unificados e enriquecidos. Aqui, as tabelas são unidas, os tipos de dados são corrigidos e novas colunas de valor de negócio (como tempo de entrega) são criadas.
- **Camada Gold:** Contém tabelas agregadas e prontas para o consumo por áreas de negócio, como analistas de dados ou ferramentas de Business Intelligence.

## Tecnologias Utilizadas

- **Linguagem:** Python
- **Processamento de Dados:** Apache Spark (via PySpark)
- **Estrutura:** Scripts Python modulares (sem notebooks)
- **Gerenciamento de Dependências:** `pip` e `requirements.txt`

## Como Executar o Projeto

1. **Clone o repositório:**
   ```bash
   git clone [URL_DO_SEU_REPOSITORIO]
   cd olist-lakehouse
   ```
2. **Crie e ative um ambiente virtual:**
   ```bash
   python -m venv venv
   source venv/bin/activate  # ou .\\venv\\Scripts\\activate no Windows
   ```
3. **Instale as dependências:**
   ```bash
   pip install -r requirements.txt
   ```
4. **Baixe os dados:** Coloque os 9 arquivos CSV do [dataset da Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) dentro da pasta `/data`.

5. **Execute o pipeline completo:**
   ```bash
   python main.py
   ```

---

## 📊 Visualizações

Os dados processados pela camada Gold foram utilizados para gerar as seguintes análises visuais:

### Receita Mensal
Este gráfico mostra a evolução da receita total da Olist ao longo do tempo, evidenciando um forte crescimento, especialmente no final de 2017.

![Gráfico de Receita Mensal](output/plots/receita_mensal.png)

### Top 10 Categorias de Produtos
Este gráfico de barras mostra as categorias de produtos com o maior número de vendas, destacando os principais mercados da empresa.

![Top 10 Categorias](output/plots/top_10_categorias.png)

## Estrutura do Lakehouse (`output/`)

Após a execução, a pasta `output/` conterá:
- `output/bronze/`: Tabelas com dados brutos em Parquet.
- `output/silver/`: Tabela `olist_sales_unified` com dados limpos e unificados.
- `output/gold/`: Tabelas de negócio agregadas, como `fct_receita_mensal` e `dim_produtos_mais_vendidos`.