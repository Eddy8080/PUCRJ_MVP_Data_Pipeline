# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # 📥 Etapa 1: Ingestão de Dados Brutos (Camada Bronze)
# MAGIC **MVP - Pipeline de Dados na Nuvem (PUC-Rio)**
# MAGIC 
# MAGIC Este notebook é responsável por:
# MAGIC 1. Configurar os caminhos de origem dos dados brutos (Kaggle / The Movies Dataset).
# MAGIC 2. Realizar a leitura dos arquivos brutos (`movies_metadata.csv`, `credits.csv`, `links.csv`, `ratings_small.csv` / `ratings.csv`).
# MAGIC 3. Adicionar metadados técnicos de ingestão (`_ingestion_timestamp`, `_source_file`).
# MAGIC 4. Persistir os dados no formato **Delta Lake** na camada **Bronze** com garantia de integridade e rastreabilidade.

# COMMAND ----------
# 1. DEFINIÇÃO DE PARÂMETROS E CAMINHOS
# Suporta Volumes do Unity Catalog ou DBFS/FileStore

# Defina aqui o caminho onde os arquivos CSV foram depositados no Databricks:
# Exemplo Unity Catalog: "/Volumes/workspace/default/bronze_raw/"
# Exemplo DBFS: "/FileStore/tables/" ou "/FileStore/movies_dataset/"
RAW_DATA_PATH = "/FileStore/tables/"

# Nome das tabelas na camada Bronze
BRONZE_METADATA_TABLE = "bronze_movies_metadata"
BRONZE_CREDITS_TABLE = "bronze_credits"
BRONZE_LINKS_TABLE = "bronze_links"
BRONZE_RATINGS_TABLE = "bronze_ratings"

print(f"Diretório de leitura dos dados brutos: {RAW_DATA_PATH}")

# COMMAND ----------
from pyspark.sql.functions import current_timestamp, input_file_name, lit
from pyspark.sql.utils import AnalysisException

def ingest_raw_csv_to_bronze(file_pattern: str, table_name: str, has_multiline: bool = False):
    """
    Lê um arquivo CSV bruto e salva como tabela Delta na camada Bronze,
    preservando os dados originais e adicionando metadados de auditoria.
    """
    file_path = f"{RAW_DATA_PATH}{file_pattern}"
    print(f"Iniciando ingestão de '{file_path}' para a tabela Bronze '{table_name}'...")
    
    try:
        # Leitura preservando os dados brutos (como strings) para não perder registros corrompidos
        reader = spark.read.format("csv") \
            .option("header", "true") \
            .option("escape", '"') \
            .option("quote", '"')
            
        if has_multiline:
            reader = reader.option("multiLine", "true")
            
        df_raw = reader.load(file_path)
        
        # Adiciona metadados de auditoria e rastreabilidade
        df_bronze = df_raw \
            .withColumn("_ingestion_timestamp", current_timestamp()) \
            .withColumn("_source_file", input_file_name())
            
        # Salva como Delta Table
        df_bronze.write.format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(table_name)
            
        count = spark.table(table_name).count()
        print(f"✅ Tabela Bronze '{table_name}' criada com sucesso! Total de registros: {count:,}")
        return df_bronze
        
    except AnalysisException as e:
        print(f"⚠️ Atenção: Arquivo não encontrado no caminho {file_path}. Detalhes: {e}")
        print("💡 Dica: Verifique se fez o upload do arquivo para o caminho correto no Databricks.")
        return None

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1.1 Ingestão de `movies_metadata.csv` (Metadados dos Filmes)

# COMMAND ----------
df_bronze_metadata = ingest_raw_csv_to_bronze(
    file_pattern="movies_metadata*.csv", 
    table_name=BRONZE_METADATA_TABLE, 
    has_multiline=True
)

if df_bronze_metadata is not None:
    display(df_bronze_metadata.limit(5))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1.2 Ingestão de `credits.csv` (Elenco e Equipe Técnica)

# COMMAND ----------
df_bronze_credits = ingest_raw_csv_to_bronze(
    file_pattern="credits*.csv", 
    table_name=BRONZE_CREDITS_TABLE, 
    has_multiline=True
)

if df_bronze_credits is not None:
    display(df_bronze_credits.limit(5))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1.3 Ingestão de `links.csv` / `links_small.csv` (Mapeamento de Chaves TMDB/IMDB)

# COMMAND ----------
df_bronze_links = ingest_raw_csv_to_bronze(
    file_pattern="links*.csv", 
    table_name=BRONZE_LINKS_TABLE, 
    has_multiline=False
)

if df_bronze_links is not None:
    display(df_bronze_links.limit(5))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1.4 Ingestão de `ratings.csv` / `ratings_small.csv` (Avaliações dos Usuários)

# COMMAND ----------
df_bronze_ratings = ingest_raw_csv_to_bronze(
    file_pattern="ratings*.csv", 
    table_name=BRONZE_RATINGS_TABLE, 
    has_multiline=False
)

if df_bronze_ratings is not None:
    display(df_bronze_ratings.limit(5))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1.5 Resumo da Camada Bronze

# COMMAND ----------
print("📊 RESUMO DAS TABELAS NA CAMADA BRONZE:")
for tbl in [BRONZE_METADATA_TABLE, BRONZE_CREDITS_TABLE, BRONZE_LINKS_TABLE, BRONZE_RATINGS_TABLE]:
    try:
        cnt = spark.table(tbl).count()
        print(f" - Tabela: {tbl.ljust(25)} | Registros: {cnt:,}")
    except Exception as ex:
        print(f" - Tabela: {tbl.ljust(25)} | Não carregada: {ex}")
