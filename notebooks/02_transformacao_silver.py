# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # 🧹 Etapa 2: Transformação, Limpeza e Padronização (Camada Silver)
# MAGIC **MVP - Pipeline de Dados na Nuvem (PUC-Rio)**
# MAGIC 
# MAGIC Este notebook executa:
# MAGIC 1. **Limpeza Cirúrgica no PySpark**: Tratamento de campos nulos, formatos inconsistentes e registros malformados.
# MAGIC 2. **Tipagem Estrita**: Conversão de tipos de dados (strings para numéricos, timestamps e datas).
# MAGIC 3. **Parsing Estruturado de JSONs**: Tratamento das colunas complexas aninhadas (`genres`, `crew`, `cast`).
# MAGIC 4. **Deduplicação e Validação de Chaves**: Remoção de duplicatas em IDs primários e verificação de integridade.
# MAGIC 5. **Persistência em Delta Lake**: Salvamento das tabelas na camada **Silver**.

# COMMAND ----------
from pyspark.sql.functions import (
    col, when, lit, regexp_replace, to_date, year, month, 
    coalesce, trim, explode, from_json, lower, monotonically_increasing_id,
    round, avg, count
)
from pyspark.sql.types import (
    ArrayType, StructType, StructField, StringType, IntegerType, DoubleType, LongType
)

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2.1 Limpeza e Padronização de `movies_metadata` ➔ `silver_movies_metadata`

# COMMAND ----------
df_bronze_meta = spark.table("bronze_movies_metadata")

# 1. Filtra registros onde o 'id' não é um inteiro válido (elimina linhas corrompidas do CSV)
df_meta_valid_id = df_bronze_meta.filter(col("id").rlike("^[0-9]+$"))

# 2. Esquema para o JSON de gêneros: [{"id": 18, "name": "Drama"}, ...]
genre_schema = ArrayType(
    StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True)
    ])
)

# 3. Limpeza, tratamento de tipos e parsing
df_silver_meta = df_meta_valid_id \
    .withColumn("id_tmdb", col("id").cast("int")) \
    .withColumn("imdb_id_clean", trim(col("imdb_id"))) \
    .withColumn("titulo", coalesce(trim(col("title")), trim(col("original_title")), lit("Sem Título"))) \
    .withColumn("titulo_original", trim(col("original_title"))) \
    .withColumn("release_date_str", col("release_date").cast("string")) \
    .withColumn(
        "data_valida_str",
        when(col("release_date_str").rlike("^[0-9]{4}-[0-9]{2}-[0-9]{2}$"), col("release_date_str")).otherwise(lit(None))
    ) \
    .withColumn("data_lancamento", to_date(col("data_valida_str"), "yyyy-MM-dd")) \
    .withColumn("ano_lancamento", year(col("data_lancamento"))) \
    .withColumn("budget_clean", regexp_replace(col("budget").cast("string"), "[^0-9.]", "")) \
    .withColumn("orcamento_usd", when((col("budget_clean") != "") & (col("budget_clean").isNotNull()), col("budget_clean").cast("double")).otherwise(lit(0.0))) \
    .withColumn("revenue_clean", regexp_replace(col("revenue").cast("string"), "[^0-9.]", "")) \
    .withColumn("receita_usd", when((col("revenue_clean") != "") & (col("revenue_clean").isNotNull()), col("revenue_clean").cast("double")).otherwise(lit(0.0))) \
    .withColumn("runtime_clean", regexp_replace(col("runtime").cast("string"), "[^0-9.]", "")) \
    .withColumn("duracao_minutos", when((col("runtime_clean") != "") & (col("runtime_clean").isNotNull()), col("runtime_clean").cast("double")).otherwise(lit(0.0))) \
    .withColumn("vote_avg_clean", regexp_replace(col("vote_average").cast("string"), "[^0-9.]", "")) \
    .withColumn("nota_media_tmdb", when((col("vote_avg_clean") != "") & (col("vote_avg_clean").isNotNull()), col("vote_avg_clean").cast("double")).otherwise(lit(0.0))) \
    .withColumn("vote_cnt_clean", regexp_replace(col("vote_count").cast("string"), "[^0-9]", "")) \
    .withColumn("total_votos_tmdb", when((col("vote_cnt_clean") != "") & (col("vote_cnt_clean").isNotNull()), col("vote_cnt_clean").cast("int")).otherwise(lit(0))) \
    .withColumn("pop_clean", regexp_replace(col("popularity").cast("string"), "[^0-9.]", "")) \
    .withColumn("popularidade", when((col("pop_clean") != "") & (col("pop_clean").isNotNull()), col("pop_clean").cast("double")).otherwise(lit(0.0))) \
    .withColumn("generos_parsed", from_json(col("genres"), genre_schema)) \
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
        col("generos_parsed"),
        col("genres").alias("generos_raw_json")
    ) \
    .dropDuplicates(["id_tmdb"])

# Persistência na camada Silver
df_silver_meta.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_movies_metadata")
print(f"✅ Tabela 'silver_movies_metadata' salva com {spark.table('silver_movies_metadata').count():,} registros.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2.2 Limpeza e Extração de `credits` ➔ `silver_credits` e `silver_pessoas`

# COMMAND ----------
df_bronze_credits = spark.table("bronze_credits")

# Filtra registros com ID válido
df_credits_valid = df_bronze_credits.filter(col("id").rlike("^[0-9]+$")) \
    .withColumn("id_tmdb", col("id").cast("int"))

# Esquemas para desaninhamento de JSONs
crew_schema = ArrayType(
    StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("job", StringType(), True),
        StructField("department", StringType(), True)
    ])
)

cast_schema = ArrayType(
    StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("character", StringType(), True),
        StructField("order", IntegerType(), True)
    ])
)

# 1. Extração de Diretores (Crew onde job == 'Director')
df_directors = df_credits_valid \
    .withColumn("crew_array", from_json(col("crew"), crew_schema)) \
    .select(
        col("id_tmdb"),
        explode(col("crew_array")).alias("crew_item")
    ) \
    .filter(col("crew_item.job") == "Director") \
    .select(
        col("id_tmdb"),
        col("crew_item.id").alias("id_pessoa_tmdb"),
        trim(col("crew_item.name")).alias("nome_pessoa"),
        lit("Director").alias("funcao")
    ) \
    .filter(col("id_pessoa_tmdb").isNotNull() & (col("nome_pessoa") != ""))

# 2. Extração dos Principais Atores (Cast até ordem 10)
df_actors = df_credits_valid \
    .withColumn("cast_array", from_json(col("cast"), cast_schema)) \
    .select(
        col("id_tmdb"),
        explode(col("cast_array")).alias("cast_item")
    ) \
    .filter(coalesce(col("cast_item.order"), lit(0)) <= 10) \
    .select(
        col("id_tmdb"),
        col("cast_item.id").alias("id_pessoa_tmdb"),
        trim(col("cast_item.name")).alias("nome_pessoa"),
        lit("Actor").alias("funcao")
    ) \
    .filter(col("id_pessoa_tmdb").isNotNull() & (col("nome_pessoa") != ""))

# 3. Unificação de Pessoas por Filme
df_pessoas_filmes = df_directors.union(df_actors).distinct()

# 4. Tabela única de Pessoas (Catálogo de Atores e Diretores)
df_silver_pessoas = df_pessoas_filmes.select("id_pessoa_tmdb", "nome_pessoa", "funcao").distinct()

# Persistência na camada Silver
df_pessoas_filmes.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_filme_pessoa_rel")
df_silver_pessoas.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_pessoas")

print(f"✅ Tabela 'silver_pessoas' salva com {spark.table('silver_pessoas').count():,} pessoas.")
print(f"✅ Tabela 'silver_filme_pessoa_rel' salva com {spark.table('silver_filme_pessoa_rel').count():,} relacionamentos.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2.3 Limpeza e Padronização de `links` e `ratings`

# COMMAND ----------
# Limpeza de Links
df_bronze_links = spark.table("bronze_links")
df_silver_links = df_bronze_links \
    .filter(col("movieId").rlike("^[0-9]+$")) \
    .withColumn("id_movielens", col("movieId").cast("int")) \
    .withColumn("imdb_id", trim(col("imdbId"))) \
    .withColumn("id_tmdb", col("tmdbId").cast("int")) \
    .filter(col("id_tmdb").isNotNull()) \
    .select("id_movielens", "imdb_id", "id_tmdb") \
    .dropDuplicates(["id_movielens"])

df_silver_links.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_links")
print(f"✅ Tabela 'silver_links' salva com {spark.table('silver_links').count():,} mapeamentos.")

# Limpeza e Agregação de Ratings dos Usuários (para enriquecer as métricas do filme)
df_bronze_ratings = spark.table("bronze_ratings")
df_silver_ratings_agg = df_bronze_ratings \
    .filter(col("movieId").rlike("^[0-9]+$") & col("rating").isNotNull()) \
    .withColumn("id_movielens", col("movieId").cast("int")) \
    .withColumn("nota_usuario", col("rating").cast("double")) \
    .groupBy("id_movielens") \
    .agg(
        round(avg("nota_usuario"), 2).alias("nota_media_usuarios"),
        count("nota_usuario").alias("total_avaliacoes_usuarios")
    )

df_silver_ratings_agg.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_ratings_agregados")
print(f"✅ Tabela 'silver_ratings_agregados' salva com {spark.table('silver_ratings_agregados').count():,} filmes avaliados.")
