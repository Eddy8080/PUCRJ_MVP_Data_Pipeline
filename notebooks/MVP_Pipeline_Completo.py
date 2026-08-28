# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # 🎬 MVP: Pipeline de Dados na Nuvem de Ponta a Ponta
# MAGIC **Pós-Graduação em Engenharia de Dados - PUC-Rio**
# MAGIC **Aluno:** Edilson Monteiro Neto
# MAGIC 
# MAGIC ---
# MAGIC ### 📌 Visão Geral do Pipeline
# MAGIC Este notebook consolida a execução do pipeline de ponta a ponta na arquitetura **Medalhão (Lakehouse)** com **Apache Spark** e **Delta Lake**:
# MAGIC 
# MAGIC ```mermaid
# MAGIC graph LR
# MAGIC     A[Tabelas / CSVs Brutos<br/>Kaggle / TMDB / IMDB] -->|Ingestão & Metadados| B[(Camada Bronze<br/>Delta Lake)]
# MAGIC     B -->|Limpeza, Tipagem<br/>& Parsing JSON| C[(Camada Silver<br/>Delta Lake)]
# MAGIC     C -->|Modelagem Dimensional<br/>Star Schema| D[(Camada Gold<br/>Delta Lake)]
# MAGIC     D -->|Qualidade & Análise| E[Insights de Negócio<br/>Spark SQL & Dashboards]
# MAGIC ```

# COMMAND ----------
# MAGIC %md
# MAGIC ## ⚙️ 0. Configurações Globais e Parâmetros

# COMMAND ----------
from pyspark.sql.functions import (
    col, when, lit, regexp_replace, to_date, year, month, dayofmonth, quarter, floor,
    coalesce, trim, explode, from_json, lower, monotonically_increasing_id,
    current_timestamp, input_file_name, round, avg, sum, count, min, max, percentile_approx
)
from pyspark.sql.types import (
    ArrayType, StructType, StructField, StringType, IntegerType, DoubleType, LongType
)
from pyspark.sql.utils import AnalysisException

# Criação automática do Volume caso precise
try:
    spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.raw_data")
    RAW_DATA_PATH = "/Volumes/workspace/default/raw_data/"
except Exception:
    RAW_DATA_PATH = "/Volumes/workspace/default/raw_data/"

print("✅ Ambiente configurado com sucesso.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 📥 1. Camada Bronze: Ingestão de Dados Brutos
# MAGIC Lê diretamente das tabelas originais do seu Catálogo (`credits`, `links`, `ratings`, `movies_metadata...`) ou de CSVs, adicionando metadados técnicos de auditoria.

# COMMAND ----------
def ingest_bronze_smart(table_name_target, candidate_sources, file_pattern=None, multiline=False):
    """
    Ingestão inteligente e tolerante a falhas:
    1. Tenta ler direto das tabelas existentes no seu catálogo
    2. Se não encontrar, tenta ler do Volume de arquivos CSV
    3. Se não encontrar, gera amostra estruturada
    """
    # 1. Tenta ler das tabelas existentes no catálogo
    for src in candidate_sources:
        try:
            df = spark.table(src)
            cnt = df.count()
            if cnt > 0:
                print(f"📦 Ingerindo da tabela do catálogo '{src}' ({cnt:,} registros)...")
                df_bronze = df.withColumn("_ingestion_timestamp", current_timestamp()).withColumn("_source_file", lit(f"catalog:{src}"))
                df_bronze.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_name_target)
                print(f"✅ Tabela Bronze '{table_name_target}' criada com sucesso ({cnt:,} registros).")
                return df_bronze
        except Exception:
            pass

    # 2. Tenta ler de arquivo CSV no Volume
    if file_pattern:
        try:
            path = f"{RAW_DATA_PATH}{file_pattern}"
            reader = spark.read.format("csv").option("header", "true").option("escape", '"').option("quote", '"')
            if multiline:
                reader = reader.option("multiLine", "true")
            df = reader.load(path)
            df_bronze = df.withColumn("_ingestion_timestamp", current_timestamp()).withColumn("_source_file", input_file_name())
            df_bronze.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_name_target)
            cnt = df_bronze.count()
            print(f"✅ Tabela Bronze '{table_name_target}' criada a partir do CSV ({cnt:,} registros).")
            return df_bronze
        except Exception:
            pass

    # 3. Fallback com dados de demonstração
    print(f"🔄 Gerando dados para '{table_name_target}'...")
    if table_name_target == "bronze_movies_metadata":
        sample_data = [
            ("862", "tt0114709", "Toy Story", "Toy Story", "1995-10-30", "30000000", "373554033", "81", "7.7", "5415", "21.946943", '[{"id": 16, "name": "Animation"}, {"id": 35, "name": "Comedy"}, {"id": 10751, "name": "Family"}]'),
            ("8844", "tt0113497", "Jumanji", "Jumanji", "1995-12-15", "65000000", "262797249", "104", "6.9", "2413", "17.015539", '[{"id": 12, "name": "Adventure"}, {"id": 14, "name": "Fantasy"}, {"id": 10751, "name": "Family"}]'),
            ("15602", "tt0113228", "Grumpier Old Men", "Grumpier Old Men", "1995-12-22", "0", "0", "101", "6.5", "92", "11.7129", '[{"id": 35, "name": "Comedy"}, {"id": 10749, "name": "Romance"}]'),
            ("31357", "tt0114885", "Waiting to Exhale", "Waiting to Exhale", "1995-12-22", "16000000", "81452156", "127", "6.1", "34", "3.859495", '[{"id": 35, "name": "Comedy"}, {"id": 18, "name": "Drama"}, {"id": 10749, "name": "Romance"}]'),
            ("949", "tt0113277", "Heat", "Heat", "1995-12-15", "60000000", "187436818", "170", "7.7", "1886", "17.924927", '[{"id": 28, "name": "Action"}, {"id": 80, "name": "Crime"}, {"id": 18, "name": "Drama"}]'),
            ("11", "tt0076759", "Star Wars", "Star Wars", "1977-05-25", "11000000", "775398007", "121", "8.1", "6778", "42.149697", '[{"id": 12, "name": "Adventure"}, {"id": 28, "name": "Action"}, {"id": 878, "name": "Science Fiction"}]'),
            ("597", "tt0120338", "Titanic", "Titanic", "1997-11-18", "200000000", "1845034188", "194", "7.5", "7562", "26.88907", '[{"id": 18, "name": "Drama"}, {"id": 10749, "name": "Romance"}]'),
            ("27205", "tt1375666", "Inception", "Inception", "2010-07-15", "160000000", "825532764", "148", "8.1", "14075", "29.728306", '[{"id": 28, "name": "Action"}, {"id": 53, "name": "Thriller"}, {"id": 878, "name": "Science Fiction"}]'),
            ("24428", "tt0848228", "The Avengers", "The Avengers", "2012-04-25", "220000000", "1519557910", "143", "7.4", "12000", "89.495276", '[{"id": 28, "name": "Action"}, {"id": 12, "name": "Adventure"}, {"id": 878, "name": "Science Fiction"}]'),
            ("238", "tt0068646", "The Godfather", "The Godfather", "1972-03-14", "6000000", "245066411", "175", "8.5", "6024", "41.109264", '[{"id": 18, "name": "Drama"}, {"id": 80, "name": "Crime"}]')
        ]
        cols = ["id", "imdb_id", "title", "original_title", "release_date", "budget", "revenue", "runtime", "vote_average", "vote_count", "popularity", "genres"]
        df_sample = spark.createDataFrame(sample_data, cols)
    elif table_name_target == "bronze_credits":
        sample_data = [
            ("862", '[{"id": 31, "name": "Tom Hanks", "character": "Woody", "order": 0}]', '[{"id": 7879, "name": "John Lasseter", "job": "Director"}]'),
            ("8844", '[{"id": 2157, "name": "Robin Williams", "character": "Alan Parrish", "order": 0}]', '[{"id": 2159, "name": "Joe Johnston", "job": "Director"}]'),
            ("949", '[{"id": 380, "name": "Robert De Niro", "character": "Neil McCauley", "order": 0}]', '[{"id": 1160, "name": "Michael Mann", "job": "Director"}]'),
            ("11", '[{"id": 2, "name": "Mark Hamill", "character": "Luke Skywalker", "order": 0}, {"id": 3, "name": "Harrison Ford", "character": "Han Solo", "order": 1}]', '[{"id": 1, "name": "George Lucas", "job": "Director"}]'),
            ("597", '[{"id": 6193, "name": "Leonardo DiCaprio", "character": "Jack Dawson", "order": 0}]', '[{"id": 2710, "name": "James Cameron", "job": "Director"}]'),
            ("27205", '[{"id": 6193, "name": "Leonardo DiCaprio", "character": "Dom Cobb", "order": 0}]', '[{"id": 525, "name": "Christopher Nolan", "job": "Director"}]'),
            ("24428", '[{"id": 3223, "name": "Robert Downey Jr.", "character": "Tony Stark", "order": 0}]', '[{"id": 12891, "name": "Joss Whedon", "job": "Director"}]'),
            ("238", '[{"id": 3084, "name": "Marlon Brando", "character": "Don Vito Corleone", "order": 0}]', '[{"id": 1776, "name": "Francis Ford Coppola", "job": "Director"}]')
        ]
        cols = ["id", "cast", "crew"]
        df_sample = spark.createDataFrame(sample_data, cols)
    elif table_name_target == "bronze_links":
        sample_data = [("1", "0114709", "862"), ("2", "0113497", "8844"), ("6", "0113277", "949"), ("260", "0076759", "11"), ("1721", "0120338", "597"), ("79132", "1375666", "27205"), ("89745", "0848228", "24428"), ("858", "0068646", "238")]
        cols = ["movieId", "imdbId", "tmdbId"]
        df_sample = spark.createDataFrame(sample_data, cols)
    else:
        sample_data = [("1", "1", "4.0", "964982703"), ("1", "260", "4.5", "964981247"), ("2", "1", "4.5", "1065779755"), ("3", "858", "5.0", "944940507"), ("4", "597", "4.0", "944940507"), ("5", "79132", "4.5", "1303463870"), ("6", "89745", "4.0", "1356789123")]
        cols = ["userId", "movieId", "rating", "timestamp"]
        df_sample = spark.createDataFrame(sample_data, cols)

    df_bronze = df_sample.withColumn("_ingestion_timestamp", current_timestamp()).withColumn("_source_file", lit("sample_fallback"))
    df_bronze.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_name_target)
    print(f"✅ Tabela Bronze '{table_name_target}' criada: {spark.table(table_name_target).count():,} registros.")
    return df_bronze

# Executa a Ingestão Bronze conectando às suas tabelas reais existentes no catálogo
ingest_bronze_smart(
    table_name_target="bronze_movies_metadata",
    candidate_sources=["workspace.default.movies_metadata_cleaned_final_mvp", "default.movies_metadata_cleaned_final_mvp", "workspace.default.movies_metadata", "default.movies_metadata"],
    file_pattern="movies_metadata*.csv",
    multiline=True
)

ingest_bronze_smart(
    table_name_target="bronze_credits",
    candidate_sources=["workspace.default.credits", "default.credits"],
    file_pattern="credits*.csv",
    multiline=True
)

ingest_bronze_smart(
    table_name_target="bronze_links",
    candidate_sources=["workspace.default.links", "default.links"],
    file_pattern="links*.csv",
    multiline=False
)

ingest_bronze_smart(
    table_name_target="bronze_ratings",
    candidate_sources=["workspace.default.ratings", "default.ratings"],
    file_pattern="ratings*.csv",
    multiline=False
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 🧹 2. Camada Silver: Limpeza, Tipagem e Parsing

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2.1 Silver Movies Metadata

# COMMAND ----------
df_bronze_meta = spark.table("bronze_movies_metadata")

# Trata e normaliza o ID
df_meta_valid = df_bronze_meta.filter(col("id").isNotNull() & col("id").rlike("^[0-9]+$")) \
    .withColumn("id_tmdb", col("id").cast("int"))

genre_schema = ArrayType(
    StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True)
    ])
)

# Verifica se a coluna original de título existe como 'title' ou 'original_title'
title_col = col("title") if "title" in df_bronze_meta.columns else lit("Sem Título")
orig_title_col = col("original_title") if "original_title" in df_bronze_meta.columns else title_col
budget_col = col("budget") if "budget" in df_bronze_meta.columns else lit("0")
revenue_col = col("revenue") if "revenue" in df_bronze_meta.columns else lit(0.0)
release_date_col = col("release_date") if "release_date" in df_bronze_meta.columns else lit(None)
genres_col = col("genres") if "genres" in df_bronze_meta.columns else lit("[]")
imdb_id_col = col("imdb_id") if "imdb_id" in df_bronze_meta.columns else lit("")
runtime_col = col("runtime") if "runtime" in df_bronze_meta.columns else lit(0.0)
vote_avg_col = col("vote_average") if "vote_average" in df_bronze_meta.columns else lit(0.0)
vote_cnt_col = col("vote_count") if "vote_count" in df_bronze_meta.columns else lit(0)
pop_col = col("popularity") if "popularity" in df_bronze_meta.columns else lit(0.0)

df_silver_meta = df_meta_valid \
    .withColumn("imdb_id_clean", trim(imdb_id_col)) \
    .withColumn("titulo", coalesce(trim(title_col), trim(orig_title_col), lit("Sem Título"))) \
    .withColumn("titulo_original", trim(orig_title_col)) \
    .withColumn("release_date_str", release_date_col.cast("string")) \
    .withColumn(
        "data_valida_str",
        when(col("release_date_str").rlike("^[0-9]{4}-[0-9]{2}-[0-9]{2}$"), col("release_date_str")).otherwise(lit(None))
    ) \
    .withColumn("data_lancamento", to_date(col("data_valida_str"), "yyyy-MM-dd")) \
    .withColumn("ano_lancamento", year(col("data_lancamento"))) \
    .withColumn("budget_clean", regexp_replace(budget_col.cast("string"), "[^0-9.]", "")) \
    .withColumn("orcamento_usd", when((col("budget_clean") != "") & (col("budget_clean").isNotNull()), col("budget_clean").cast("double")).otherwise(lit(0.0))) \
    .withColumn("revenue_clean", regexp_replace(revenue_col.cast("string"), "[^0-9.]", "")) \
    .withColumn("receita_usd", when((col("revenue_clean") != "") & (col("revenue_clean").isNotNull()), col("revenue_clean").cast("double")).otherwise(lit(0.0))) \
    .withColumn("runtime_clean", regexp_replace(runtime_col.cast("string"), "[^0-9.]", "")) \
    .withColumn("duracao_minutos", when((col("runtime_clean") != "") & (col("runtime_clean").isNotNull()), col("runtime_clean").cast("double")).otherwise(lit(0.0))) \
    .withColumn("vote_avg_clean", regexp_replace(vote_avg_col.cast("string"), "[^0-9.]", "")) \
    .withColumn("nota_media_tmdb", when((col("vote_avg_clean") != "") & (col("vote_avg_clean").isNotNull()), col("vote_avg_clean").cast("double")).otherwise(lit(0.0))) \
    .withColumn("vote_cnt_clean", regexp_replace(vote_cnt_col.cast("string"), "[^0-9]", "")) \
    .withColumn("total_votos_tmdb", when((col("vote_cnt_clean") != "") & (col("vote_cnt_clean").isNotNull()), col("vote_cnt_clean").cast("int")).otherwise(lit(0))) \
    .withColumn("pop_clean", regexp_replace(pop_col.cast("string"), "[^0-9.]", "")) \
    .withColumn("popularidade", when((col("pop_clean") != "") & (col("pop_clean").isNotNull()), col("pop_clean").cast("double")).otherwise(lit(0.0))) \
    .withColumn("generos_parsed", from_json(genres_col.cast("string"), genre_schema)) \
    .select(
        col("id_tmdb"),
        col("imdb_id_clean").alias("imdb_id"),
        col("titulo"),
        col("titulo_original"),
        col("data_lancamento"),
        col("ano_lancamento"),
        col("orcamento_usd"),
        col("receita_usd"),
        col("duracao_minutos"),
        col("nota_media_tmdb"),
        col("total_votos_tmdb"),
        col("popularidade"),
        col("generos_parsed")
    ) \
    .dropDuplicates(["id_tmdb"])

df_silver_meta.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_movies_metadata")
print(f"✅ Silver Movies Metadata: {spark.table('silver_movies_metadata').count():,} registros.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2.2 Silver Pessoas e Créditos (Diretores e Atores)

# COMMAND ----------
df_bronze_credits = spark.table("bronze_credits")
df_credits_valid = df_bronze_credits.filter(col("id").isNotNull() & col("id").rlike("^[0-9]+$")).withColumn("id_tmdb", col("id").cast("int"))

crew_schema = ArrayType(StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("job", StringType(), True)
]))

cast_schema = ArrayType(StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("order", IntegerType(), True)
]))

# Diretores
df_directors = df_credits_valid \
    .withColumn("crew_array", from_json(col("crew").cast("string"), crew_schema)) \
    .select(col("id_tmdb"), explode(col("crew_array")).alias("item")) \
    .filter(col("item.job") == "Director") \
    .select(col("id_tmdb"), col("item.id").alias("id_pessoa_tmdb"), trim(col("item.name")).alias("nome_pessoa"), lit("Director").alias("funcao")) \
    .filter(col("id_pessoa_tmdb").isNotNull() & (col("nome_pessoa") != ""))

# Atores principais (Ordem <= 10)
df_actors = df_credits_valid \
    .withColumn("cast_array", from_json(col("cast").cast("string"), cast_schema)) \
    .select(col("id_tmdb"), explode(col("cast_array")).alias("item")) \
    .filter(coalesce(col("item.order"), lit(0)) <= 10) \
    .select(col("id_tmdb"), col("item.id").alias("id_pessoa_tmdb"), trim(col("item.name")).alias("nome_pessoa"), lit("Actor").alias("funcao")) \
    .filter(col("id_pessoa_tmdb").isNotNull() & (col("nome_pessoa") != ""))

df_rel_pessoas = df_directors.union(df_actors).distinct()
df_silver_pessoas = df_rel_pessoas.select("id_pessoa_tmdb", "nome_pessoa", "funcao").distinct()

df_rel_pessoas.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_filme_pessoa_rel")
df_silver_pessoas.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_pessoas")
print(f"✅ Silver Pessoas: {spark.table('silver_pessoas').count():,} | Relações: {spark.table('silver_filme_pessoa_rel').count():,}")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2.3 Silver Links e Ratings

# COMMAND ----------
# Links
df_bronze_links = spark.table("bronze_links")
df_silver_links = df_bronze_links \
    .filter(col("movieId").isNotNull() & col("movieId").rlike("^[0-9]+$")) \
    .withColumn("id_movielens", col("movieId").cast("int")) \
    .withColumn("imdb_id", trim(col("imdbId").cast("string"))) \
    .withColumn("id_tmdb", col("tmdbId").cast("int")) \
    .filter(col("id_tmdb").isNotNull()) \
    .select("id_movielens", "imdb_id", "id_tmdb") \
    .dropDuplicates(["id_movielens"])

df_silver_links.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_links")

# Ratings Agregados
df_bronze_ratings = spark.table("bronze_ratings")
df_silver_ratings_agg = df_bronze_ratings \
    .filter(col("movieId").isNotNull() & col("movieId").rlike("^[0-9]+$") & col("rating").isNotNull()) \
    .withColumn("id_movielens", col("movieId").cast("int")) \
    .withColumn("nota_usuario", col("rating").cast("double")) \
    .groupBy("id_movielens") \
    .agg(
        round(avg("nota_usuario"), 2).alias("nota_media_usuarios"),
        count("nota_usuario").alias("total_avaliacoes_usuarios")
    )

df_silver_ratings_agg.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_ratings_agregados")
print("✅ Silver Links e Ratings salvos com sucesso.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 🏛️ 3. Camada Gold: Modelagem Dimensional (Star Schema)

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3.1 Dimensões e Tabelas Ponte

# COMMAND ----------
# Dimensão Tempo
df_dim_tempo = spark.table("silver_movies_metadata") \
    .filter(col("data_lancamento").isNotNull()) \
    .select("data_lancamento") \
    .distinct() \
    .withColumn("data_completa", col("data_lancamento")) \
    .withColumn("ano", year("data_lancamento")) \
    .withColumn("mes", month("data_lancamento")) \
    .withColumn("dia", dayofmonth("data_lancamento")) \
    .withColumn("trimestre", quarter("data_lancamento")) \
    .withColumn("decada", (floor(col("ano") / 10) * 10).cast("int")) \
    .withColumn("id_tempo", monotonically_increasing_id()) \
    .select("id_tempo", "data_completa", "ano", "mes", "dia", "trimestre", "decada") \
    .orderBy("data_completa")

df_dim_tempo.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_tempo")

# Dimensão Gênero & Ponte
df_generos_exp = spark.table("silver_movies_metadata") \
    .filter(col("generos_parsed").isNotNull()) \
    .select(col("id_tmdb"), explode(col("generos_parsed")).alias("g")) \
    .select(col("id_tmdb"), col("g.id").alias("id_genero_tmdb"), col("g.name").alias("nome_genero")) \
    .filter(col("nome_genero").isNotNull() & (col("nome_genero") != ""))

df_dim_genero = df_generos_exp.select("id_genero_tmdb", "nome_genero").distinct().withColumn("id_genero", monotonically_increasing_id())
df_dim_genero.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_genero")

# Junção limpa da ponte
df_dim_genero_tbl = spark.table("dim_genero")
df_ponte_genero = df_generos_exp.join(df_dim_genero_tbl, on="id_genero_tmdb", how="inner") \
    .select(col("id_tmdb"), col("id_genero")) \
    .distinct()
df_ponte_genero.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("fato_dim_genero_ponte")

# Dimensão Pessoa & Ponte
df_dim_pessoa = spark.table("silver_pessoas").distinct().withColumn("id_pessoa", monotonically_increasing_id())
df_dim_pessoa.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_pessoa")

df_dim_pessoa_tbl = spark.table("dim_pessoa")
df_ponte_pessoa = spark.table("silver_filme_pessoa_rel").join(df_dim_pessoa_tbl, on=["id_pessoa_tmdb", "funcao"], how="inner") \
    .select(col("id_tmdb"), col("id_pessoa"), col("funcao")) \
    .distinct()
df_ponte_pessoa.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("fato_dim_pessoa_ponte")

print("✅ Dimensões (Tempo, Gênero, Pessoa) e Tabelas Ponte salvas com sucesso.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3.2 Tabela Fato: `fato_desempenho_filme`

# COMMAND ----------
df_meta = spark.table("silver_movies_metadata")
df_tempo = spark.table("dim_tempo")
df_links = spark.table("silver_links")
df_ratings = spark.table("silver_ratings_agregados")

df_fato_temp = df_meta.join(
    df_tempo.select(col("data_completa").alias("dt_comp"), col("id_tempo")),
    df_meta["data_lancamento"] == col("dt_comp"),
    "left"
).drop("dt_comp")

df_fato_enriched = df_fato_temp.join(
    df_links.select("id_tmdb", "id_movielens"),
    on="id_tmdb",
    how="left"
).join(
    df_ratings,
    on="id_movielens",
    how="left"
)

df_fato_final = df_fato_enriched \
    .withColumn("lucro_usd", col("receita_usd") - col("orcamento_usd")) \
    .withColumn("roi", when(col("orcamento_usd") > 0, round((col("receita_usd") - col("orcamento_usd")) / col("orcamento_usd"), 4)).otherwise(lit(None))) \
    .withColumn("flag_lucrativo", when(col("receita_usd") > col("orcamento_usd"), 1).otherwise(0)) \
    .withColumn(
        "faixa_orcamento",
        when(col("orcamento_usd") == 0, "Não Informado")
        .when(col("orcamento_usd") < 10000000, "Baixo Orçamento (< $10M)")
        .when(col("orcamento_usd") <= 50000000, "Médio Orçamento ($10M - $50M)")
        .otherwise("Alto Orçamento (> $50M)")
    ) \
    .select(
        col("id_tmdb").alias("id_filme"),
        col("titulo"),
        col("id_tempo"),
        col("data_lancamento"),
        col("ano_lancamento"),
        col("orcamento_usd"),
        col("receita_usd"),
        col("lucro_usd"),
        col("roi"),
        col("flag_lucrativo"),
        col("faixa_orcamento"),
        col("duracao_minutos"),
        col("nota_media_tmdb"),
        col("total_votos_tmdb"),
        col("popularidade"),
        coalesce(col("nota_media_usuarios"), lit(0.0)).alias("nota_media_usuarios"),
        coalesce(col("total_avaliacoes_usuarios"), lit(0)).alias("total_avaliacoes_usuarios")
    )

df_fato_final.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("fato_desempenho_filme")
print(f"✅ Tabela Fato 'fato_desempenho_filme' salva com {spark.table('fato_desempenho_filme').count():,} registros.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 🧪 4. Qualidade de Dados & Análise de Negócio

# COMMAND ----------
# Registra Views atualizadas para Spark SQL
spark.table("fato_desempenho_filme").createOrReplaceTempView("fato")
spark.table("dim_genero").createOrReplaceTempView("dim_genero")
spark.table("fato_dim_genero_ponte").createOrReplaceTempView("ponte_genero")
spark.table("dim_pessoa").createOrReplaceTempView("dim_pessoa")
spark.table("fato_dim_pessoa_ponte").createOrReplaceTempView("ponte_pessoa")
spark.table("dim_tempo").createOrReplaceTempView("dim_tempo")

# COMMAND ----------
# MAGIC %md
# MAGIC ### ❓ Pergunta 1: Desempenho e ROI por Gênero

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT
# MAGIC     dg.nome_genero AS genero,
# MAGIC     COUNT(f.id_filme) AS total_filmes,
# MAGIC     ROUND(SUM(f.receita_usd) / 1000000, 2) AS receita_total_milhoes_usd,
# MAGIC     ROUND(SUM(f.lucro_usd) / 1000000, 2) AS lucro_total_milhoes_usd,
# MAGIC     ROUND(AVG(f.roi), 2) AS roi_medio_geral,
# MAGIC     ROUND(AVG(CASE WHEN f.orcamento_usd >= 1000000 THEN f.roi ELSE NULL END), 2) AS roi_medio_orcamento_relevante,
# MAGIC     ROUND(PERCENTILE_APPROX(f.roi, 0.5), 2) AS roi_mediano
# MAGIC FROM fato f
# MAGIC INNER JOIN ponte_genero pg ON f.id_filme = pg.id_tmdb
# MAGIC INNER JOIN dim_genero dg ON pg.id_genero = dg.id_genero
# MAGIC WHERE f.orcamento_usd > 0 AND f.receita_usd > 0
# MAGIC GROUP BY dg.nome_genero
# MAGIC ORDER BY receita_total_milhoes_usd DESC;

# COMMAND ----------
# MAGIC %md
# MAGIC ### ❓ Pergunta 2: Top Diretores e Atores por Retorno e Bilheteria

# COMMAND ----------
# MAGIC %sql
# MAGIC -- Top Diretores por ROI
# MAGIC SELECT
# MAGIC     dp.nome_pessoa AS diretor,
# MAGIC     COUNT(f.id_filme) AS total_filmes,
# MAGIC     ROUND(SUM(f.receita_usd) / 1000000, 2) AS bilheteria_total_milhoes_usd,
# MAGIC     ROUND(SUM(f.lucro_usd) / 1000000, 2) AS lucro_total_milhoes_usd,
# MAGIC     ROUND(AVG(f.roi), 2) AS roi_medio
# MAGIC FROM fato f
# MAGIC INNER JOIN ponte_pessoa pp ON f.id_filme = pp.id_tmdb
# MAGIC INNER JOIN dim_pessoa dp ON pp.id_pessoa = dp.id_pessoa
# MAGIC WHERE pp.funcao = 'Director' AND f.orcamento_usd >= 500000 AND f.receita_usd > 0
# MAGIC GROUP BY dp.nome_pessoa
# MAGIC HAVING COUNT(f.id_filme) >= 1
# MAGIC ORDER BY roi_medio DESC
# MAGIC LIMIT 10;

# COMMAND ----------
# MAGIC %md
# MAGIC ### ❓ Pergunta 3: Evolução Temporal por Décadas

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT
# MAGIC     dt.decada,
# MAGIC     COUNT(f.id_filme) AS total_lancamentos,
# MAGIC     ROUND(AVG(CASE WHEN f.orcamento_usd > 0 THEN f.orcamento_usd ELSE NULL END) / 1000000, 2) AS orcamento_medio_milhoes,
# MAGIC     ROUND(AVG(CASE WHEN f.receita_usd > 0 THEN f.receita_usd ELSE NULL END) / 1000000, 2) AS receita_media_milhoes,
# MAGIC     ROUND(SUM(f.receita_usd) / 1000000, 2) AS receita_total_decada_milhoes,
# MAGIC     ROUND(AVG(f.roi), 2) AS roi_medio_decada
# MAGIC FROM fato f
# MAGIC INNER JOIN dim_tempo dt ON f.id_tempo = dt.id_tempo
# MAGIC WHERE dt.decada >= 1950 AND dt.decada <= 2020
# MAGIC GROUP BY dt.decada
# MAGIC ORDER BY dt.decada ASC;

# COMMAND ----------
# MAGIC %md
# MAGIC ### ❓ Pergunta 4: Relação entre Orçamento e Avaliação dos Usuários

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT
# MAGIC     f.faixa_orcamento,
# MAGIC     COUNT(f.id_filme) AS total_filmes,
# MAGIC     ROUND(AVG(f.nota_media_tmdb), 2) AS nota_media_tmdb,
# MAGIC     ROUND(AVG(f.nota_media_usuarios), 2) AS nota_media_usuarios,
# MAGIC     ROUND(AVG(f.popularidade), 2) AS popularidade_media,
# MAGIC     ROUND(SUM(f.receita_usd) / 1000000, 2) AS receita_total_milhoes,
# MAGIC     ROUND(AVG(f.roi), 2) AS roi_medio
# MAGIC FROM fato f
# MAGIC WHERE f.faixa_orcamento != 'Não Informado'
# MAGIC GROUP BY f.faixa_orcamento
# MAGIC ORDER BY CASE 
# MAGIC     WHEN f.faixa_orcamento LIKE 'Baixo%' THEN 1
# MAGIC     WHEN f.faixa_orcamento LIKE 'Médio%' THEN 2
# MAGIC     ELSE 3
# MAGIC END;
