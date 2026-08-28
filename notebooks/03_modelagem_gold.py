# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # 🏛️ Etapa 3: Modelagem Dimensional - Esquema Estrela (Camada Gold)
# MAGIC **MVP - Pipeline de Dados na Nuvem (PUC-Rio)**
# MAGIC 
# MAGIC Este notebook constrói a camada de consumo analítico (**Gold**) estruturada em um **Esquema Estrela (Star Schema)** com tabelas ponte para relacionamentos N:N:
# MAGIC 
# MAGIC * 📅 **`dim_tempo`**: Dimensão temporal com grão de data, ano, mês, dia, trimestre e década.
# MAGIC * 🎭 **`dim_genero`**: Dimensão de gêneros cinematográficos com Surrogate Key.
# MAGIC * 🎬 **`dim_pessoa`**: Dimensão de diretores e atores com Surrogate Key.
# MAGIC * 🔗 **`fato_dim_genero_ponte`**: Tabela ponte (Bridge Table) N:N entre Filmes e Gêneros.
# MAGIC * 🔗 **`fato_dim_pessoa_ponte`**: Tabela ponte (Bridge Table) N:N entre Filmes e Pessoas (Elenco/Direção).
# MAGIC * ⭐ **`fato_desempenho_filme`**: Tabela fato central com métricas financeiras (Orçamento, Receita, Lucro, ROI) e de engajamento (TMDB e Avaliações de Usuários).

# COMMAND ----------
from pyspark.sql.functions import (
    col, explode, when, lit, coalesce, round, 
    monotonically_increasing_id, year, month, dayofmonth, quarter, floor
)

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3.1 Construção de `dim_tempo`

# COMMAND ----------
df_meta = spark.table("silver_movies_metadata")

df_dim_tempo = df_meta \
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
print(f"✅ Tabela 'dim_tempo' criada com {spark.table('dim_tempo').count():,} registros.")
display(spark.table("dim_tempo").limit(5))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3.2 Construção de `dim_genero` e `fato_dim_genero_ponte`

# COMMAND ----------
# 1. Desaninha o array de gêneros
df_generos_exploded = df_meta \
    .filter(col("generos_parsed").isNotNull()) \
    .select(
        col("id_tmdb"),
        explode(col("generos_parsed")).alias("g")
    ) \
    .select(
        col("id_tmdb"),
        col("g.id").alias("id_genero_tmdb"),
        col("g.name").alias("nome_genero")
    ) \
    .filter(col("nome_genero").isNotNull() & (col("nome_genero") != ""))

# 2. Dimensão de Gênero (Valores Únicos)
df_dim_genero = df_generos_exploded \
    .select("id_genero_tmdb", "nome_genero") \
    .distinct() \
    .withColumn("id_genero", monotonically_increasing_id())

df_dim_genero.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_genero")

# 3. Tabela Ponte (Filme x Gênero)
df_dim_genero_tbl = spark.table("dim_genero")
df_ponte_genero = df_generos_exploded.join(
    df_dim_genero_tbl,
    on="id_genero_tmdb",
    how="inner"
).select(
    col("id_tmdb"),
    col("id_genero")
).distinct()

df_ponte_genero.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("fato_dim_genero_ponte")

print(f"✅ Tabela 'dim_genero' criada com {spark.table('dim_genero').count():,} gêneros.")
print(f"✅ Tabela 'fato_dim_genero_ponte' criada com {spark.table('fato_dim_genero_ponte').count():,} associações.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3.3 Construção de `dim_pessoa` e `fato_dim_pessoa_ponte`

# COMMAND ----------
df_pessoas_raw = spark.table("silver_pessoas")
df_rel_pessoas = spark.table("silver_filme_pessoa_rel")

# 1. Dimensão Pessoa com Chave Substituta
df_dim_pessoa = df_pessoas_raw \
    .select("id_pessoa_tmdb", "nome_pessoa", "funcao") \
    .distinct() \
    .withColumn("id_pessoa", monotonically_increasing_id())

df_dim_pessoa.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_pessoa")

# 2. Tabela Ponte (Filme x Pessoa)
df_dim_pessoa_tbl = spark.table("dim_pessoa")
df_ponte_pessoa = df_rel_pessoas.join(
    df_dim_pessoa_tbl,
    on=["id_pessoa_tmdb", "funcao"],
    how="inner"
).select(
    col("id_tmdb"),
    col("id_pessoa"),
    col("funcao")
).distinct()

df_ponte_pessoa.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("fato_dim_pessoa_ponte")

print(f"✅ Tabela 'dim_pessoa' criada com {spark.table('dim_pessoa').count():,} pessoas.")
print(f"✅ Tabela 'fato_dim_pessoa_ponte' criada com {spark.table('fato_dim_pessoa_ponte').count():,} associações.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3.4 Construção da Tabela Central `fato_desempenho_filme`

# COMMAND ----------
df_meta = spark.table("silver_movies_metadata")
df_tempo = spark.table("dim_tempo")
df_links = spark.table("silver_links")
df_ratings = spark.table("silver_ratings_agregados")

# 1. Junção com dim_tempo para obter surrogate key temporal
df_fato_temp = df_meta.join(
    df_tempo.select(col("data_completa").alias("dt_comp"), col("id_tempo")),
    df_meta["data_lancamento"] == col("dt_comp"),
    "left"
).drop("dt_comp")

# 2. Junção com links e ratings para enriquecer com avaliações de usuários
df_fato_enriched = df_fato_temp.join(
    df_links.select("id_tmdb", "id_movielens"),
    on="id_tmdb",
    how="left"
).join(
    df_ratings,
    on="id_movielens",
    how="left"
)

# 3. Cálculo de Métricas Financeiras e Indicadores de Negócio
df_fato_final = df_fato_enriched \
    .withColumn("lucro_usd", col("receita_usd") - col("orcamento_usd")) \
    .withColumn(
        "roi",
        when(col("orcamento_usd") > 0, round((col("receita_usd") - col("orcamento_usd")) / col("orcamento_usd"), 4))
        .otherwise(lit(None))
    ) \
    .withColumn(
        "flag_lucrativo",
        when(col("receita_usd") > col("orcamento_usd"), 1).otherwise(0)
    ) \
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

# Persistência da Fato em Delta Lake
df_fato_final.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("fato_desempenho_filme")

print(f"✅ Tabela Fato 'fato_desempenho_filme' salva com sucesso! Total: {spark.table('fato_desempenho_filme').count():,} filmes.")
display(spark.table("fato_desempenho_filme").limit(10))
