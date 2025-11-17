# Databricks notebook source
# CÉLULA 1: EXTRAÇÃO
# ...
# 3. Metadados Kaggle (Fato) - CORREÇÃO DE NOME DA TABELA
df_metadata_raw = spark.table("movies_metadata_cleaned_final_mvp") # <-- DEVE SER O NOME LIMPO
print("DF 3: Metadata (Orçamento, Faturamento) Carregado.")
# ...

# COMMAND ----------

from pyspark.sql.functions import col, year, when, regexp_replace, lit, coalesce

# 1. PREPARAÇÃO DOS DADOS DE RATINGS
# Renomeia 'movieId' para 'id_movie' (chave primária)
df_ratings_clean = df_ratings_raw.withColumnRenamed("movieId", "id_movie")

# 2. PASSO A: Ligar Ratings (Kaggle) com Links (TMDB)
# O df_ratings_clean (que contém o userId) junta com df_links (que tem a chave TMDB)
df_fatos_parciais = df_ratings_clean.join(
    df_links,
    df_ratings_clean["id_movie"] == df_links["movieId"], # Junção por movieId
    "inner" 
).select(
    df_ratings_clean["id_movie"], 
    df_ratings_clean["userId"], # <--- GARANTINDO A SELEÇÃO DO userId NO PASSO INICIAL
    col("rating").alias("rating_usuario"), 
    col("timestamp"),
    "imdbId", 
    "tmdbId"
)

# 3. PASSO B: Ligar com Metadata (Orçamento/Faturamento)
# Limpeza e conversão de ID: O ID do Metadata é o TMDB ID (que precisa ser INT)
df_metadata_clean = df_metadata_raw.withColumn("tmdbId_int", col("id").cast("int")).filter(col("tmdbId_int").isNotNull())

# Junção final dos Fatos - CRIAÇÃO DO df_fato_base
df_fato_base = df_fatos_parciais.join(
    df_metadata_clean,
    df_fatos_parciais["tmdbId"] == df_metadata_clean["tmdbId_int"],
    "inner" 
).select(
    df_fatos_parciais["id_movie"],      # Chave de Filme
    df_fatos_parciais["userId"],        # <--- GARANTINDO A SELEÇÃO FINAL
    df_fatos_parciais["rating_usuario"],# Métrica
    df_fatos_parciais["timestamp"],
    col("budget"), 
    col("revenue"),
    col("release_date"),
    col("genres").alias("genres_json") 
)

print("✅ Célula 2: df_fato_base criado com chaves id_movie e userId.")

# COMMAND ----------

from pyspark.sql.functions import coalesce, when, lit, col, regexp_replace

nome_tabela_fato = "fato_desempenho_filme"

# CÓDIGO DE CÁLCULO DO ROI E CRIAÇÃO DO DF FATO FINAL
# 1. Trata budget (STRING suja) e revenue (LONG limpo)
df_fato_transformado = df_fato_base.withColumn(
    # Tentativa de limpar a string budget antes da conversão para LONG
    "budget_clean",
    regexp_replace(col("budget"), "[^0-9]", "") # Remove caracteres não numéricos
).withColumn(
    "budget_usd", 
    coalesce(col("budget_clean").cast("long"), lit(0)) # Tenta converter a string limpa
).withColumn(
    "revenue_usd", 
    # Revenue já é LONG, apenas trata NULLs
    coalesce(col("revenue").cast("long"), lit(0))
)

# 2. Cria a métrica ROI: (Receita - Custo) / Custo
df_fato_final = df_fato_transformado.withColumn(
    "ROI",
    when(col("budget_usd") > 0, (col("revenue_usd") - col("budget_usd")) / col("budget_usd"))
    .otherwise(lit(None).cast("double"))
).select(
    col("id_movie"), 
    col("userId"),
    col("rating_usuario"),
    col("timestamp"),
    col("budget_usd"),
    col("revenue_usd"),
    col("ROI"),
    col("release_date"),
    col("genres_json")
)

# FASE L: CARGA (Salvamento da Tabela Fato)
df_fato_final.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(nome_tabela_fato)

print(f"✅ Célula 3: Tabela Fato '{nome_tabela_fato}' salva no Delta Lake com sucesso.")

# COMMAND ----------

from pyspark.sql.functions import col, year, month, dayofmonth, to_date, monotonically_increasing_id

nome_tabela_fato = "fato_desempenho_filme"

# 1. Leitura do Fato (para extrair as datas)
df_fato_pronto = spark.table(nome_tabela_fato) 

# Seleciona as datas únicas e limpa valores nulos
df_dates = df_fato_pronto.select("release_date").distinct()

# 2. Cria as colunas de Tempo
df_dim_tempo = df_dates.withColumn(
    "data_completa",
    to_date(col("release_date"), "yyyy-MM-dd") # Converte string para tipo Date
).filter(col("data_completa").isNotNull()) 

# 3. Extrai Atributos da Dimensão e Adiciona Chave Substituta
df_dim_tempo = df_dim_tempo.select(
    col("data_completa"),
    year(col("data_completa")).alias("ano"),
    month(col("data_completa")).alias("mes"),
    dayofmonth(col("data_completa")).alias("dia")
).distinct().orderBy("data_completa")

# Adiciona a chave primária da dimensão
df_dim_tempo = df_dim_tempo.withColumn("id_tempo", monotonically_increasing_id())

# 4. Carga (L): Salvar a Dimensão no Delta Lake
df_dim_tempo.write.format("delta").mode("overwrite").saveAsTable("dim_tempo")

print("\n✅ Célula 4: Dimensão de Tempo (Dim_Tempo) criada e salva.")
display(df_dim_tempo.limit(5))

# COMMAND ----------

from pyspark.sql.functions import col, explode, from_json, lit, monotonically_increasing_id
from pyspark.sql.types import ArrayType, StringType, StructType, StructField

nome_tabela_fato = "fato_desempenho_filme"
df_fato_pronto = spark.table(nome_tabela_fato)

# 1. Definir o Esquema JSON
# A string JSON de gêneros se parece com: [{"id": 35, "name": "Comedy"}, ...]
genre_schema = ArrayType(
    StructType([
        StructField("id", StringType(), True),
        StructField("name", StringType(), True)
    ])
)

# 2. Desnormalizar (Explode) a Coluna de Gêneros
df_genres_exploded = df_fato_pronto.select(
    col("id_movie"), 
    # Analisa a string JSON de 'genres_json' para criar um array de structs
    from_json(col("genres_json"), genre_schema).alias("genres")
)

# 3. Cria uma linha para cada Gênero
# O 'explode' transforma cada item do array 'genres' em uma nova linha
df_genres_desnormalizado = df_genres_exploded.select(
    col("id_movie"),
    explode(col("genres")).alias("genre_info")
).select(
    col("id_movie"),
    col("genre_info.id").alias("id_genero_tmdb"),
    col("genre_info.name").alias("nome_genero")
).filter(col("nome_genero").isNotNull()) # Remove gêneros nulos

# 4. Criar a Dimensão de Gênero (Apenas valores únicos)
df_dim_genero = df_genres_desnormalizado.select("id_genero_tmdb", "nome_genero").distinct()

# 5. Adicionar a Chave Substituta e Salvar (Carga)
df_dim_genero = df_dim_genero.withColumn("id_genero", monotonically_increasing_id())
df_dim_genero.write.format("delta").mode("overwrite").saveAsTable("dim_genero")

print("\n✅ Célula 5: Dimensão de Gênero (Dim_Genero) criada e salva.")
display(df_dim_genero.limit(10))

# COMMAND ----------

from pyspark.sql.functions import col, explode, from_json
from pyspark.sql.types import ArrayType, StringType, StructType, StructField

# Leitura das tabelas necessárias
df_fato_pronto = spark.table("fato_desempenho_filme") 
df_dim_genero = spark.table("dim_genero") 

# 1. Definir o Esquema JSON
genre_schema = ArrayType(
    StructType([
        StructField("id", StringType(), True),
        StructField("name", StringType(), True)
    ])
)

# 2. Desnormalizar e Explode os Gêneros do Fato (Novamente)
df_exploded = df_fato_pronto.select(
    col("id_movie"), 
    # Analisa a string JSON de 'genres_json'
    from_json(col("genres_json"), genre_schema).alias("genres")
).select(
    col("id_movie"),
    explode(col("genres")).alias("genre_info")
).select(
    col("id_movie"),
    col("genre_info.id").alias("id_genero_tmdb"), # ID original do TMDB
    col("genre_info.name").alias("nome_genero")
).filter(col("nome_genero").isNotNull()) 

# 3. Junção com a Dimensão de Gênero
# Liga o ID original (id_genero_tmdb) com o ID substituto (id_genero)
df_ponte_genero = df_exploded.join(
    df_dim_genero,
    df_exploded["id_genero_tmdb"] == df_dim_genero["id_genero_tmdb"],
    "inner"
).select(
    df_exploded["id_movie"],
    df_dim_genero["id_genero"] # <--- A CHAVE FINAL
).distinct()

# 4. Carga (L): Salvar a Tabela Ponte
df_ponte_genero.write.format("delta").mode("overwrite").saveAsTable("fato_dim_genero_ponte")

print("\n✅ Célula 6: Tabela Ponte (Fato_Dim_Genero) criada e salva com sucesso.")
display(df_ponte_genero.limit(5))

# COMMAND ----------

from pyspark.sql.functions import col, explode, from_json
from pyspark.sql.types import ArrayType, StringType, StructType, StructField, IntegerType

# Leitura da tabela de créditos
# Assumimos que você carregou o credits.csv na Célula 1 como 'credits'
df_credits = spark.table("default.credits") 

# Definir o Esquema JSON para as colunas 'cast' e 'crew' (Elenco e Equipe)
# Focamos em nome e ID
person_schema = ArrayType(
    StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("job", StringType(), True), # Para identificar o Diretor
        StructField("character", StringType(), True) # Para identificar Ator
    ])
)

# 1. Desnormalizar o 'crew' (para pegar o Diretor)
df_crew_exploded = df_credits.select(
    col("id").alias("tmdbId"), # O 'id' do credits é o tmdbId
    from_json(col("crew"), person_schema).alias("crew_info")
).select(
    col("tmdbId"),
    explode(col("crew_info")).alias("person")
).select(
    col("tmdbId"),
    col("person.id").alias("id_pessoa_tmdb"),
    col("person.name").alias("nome_pessoa"),
    col("person.job").alias("funcao")
).filter(col("funcao").isin("Director", "Actor", "Actress")) # Filtra funções relevantes

# 2. Criar a Dimensão Pessoa (Apenas valores únicos)
df_dim_pessoa = df_crew_exploded.select("id_pessoa_tmdb", "nome_pessoa").distinct()

# 3. Adicionar a Chave Substituta e Salvar (Carga)
df_dim_pessoa = df_dim_pessoa.withColumn("id_pessoa", monotonically_increasing_id())
df_dim_pessoa.write.format("delta").mode("overwrite").saveAsTable("dim_pessoa")

print("\n✅ Célula 7: Dimensão Pessoa (Dim_Pessoa) criada e salva com sucesso.")
display(df_dim_pessoa.limit(5))

# COMMAND ----------

from pyspark.sql.functions import col, sum, when, count, isnull, round

nome_fato = "fato_desempenho_filme"
df_fato_pronto = spark.table(nome_fato)

print(f"--- 📊 Análise de Qualidade: Tabela {nome_fato} ---")

# 1. Contagem Total de Registros
total_registros = df_fato_pronto.count()
print(f"Total de Registros na Tabela Fato: {total_registros}")

# 2. Verificação de Chaves Primárias e Métricas (Contagem de Nulos/Zeros)
df_qualidade = df_fato_pronto.agg(
    # Verifica a chave principal
    count(when(isnull(col("id_movie")), True)).alias("Nulos_id_movie"),
    # Verifica a coluna de Gênero (necessário para a próxima junção)
    count(when(isnull(col("genres_json")), True)).alias("Nulos_genres_json"),
    
    # Verifica as métricas (ROI pode ser NULL, mas Budget não deve ser NULL/Zero)
    count(when(col("budget_usd") == 0, True)).alias("Zeros_budget_usd"),
    count(when(col("revenue_usd") == 0, True)).alias("Zeros_revenue_usd"),
    
    # Porcentagem de filmes que possuem dados financeiros (budget > 0)
    round(sum(when(col("budget_usd") > 0, 1).otherwise(0)) / total_registros * 100, 2).alias("Percentual_com_Financas")
)

print("\n--- Resultados de Integridade ---")
df_qualidade.show(truncate=False)

# 3. Verificação da Tabela Ponte (Integridade de Gênero)
df_ponte = spark.table("fato_dim_genero_ponte")
total_ponte = df_ponte.count()
print(f"\nTotal de Ligações Gênero/Filme (Ponte): {total_ponte}")
print(f"Registros com id_movie nulo na Ponte: {df_ponte.filter(col('id_movie').isNull()).count()}")

# COMMAND ----------

from pyspark.sql.functions import col, sum, avg, round, count

# 1. Cria Views Temporárias para o SQL
spark.table("fato_desempenho_filme").createOrReplaceTempView("fato")
spark.table("dim_genero").createOrReplaceTempView("dim_genero")
spark.table("fato_dim_genero_ponte").createOrReplaceTempView("ponte_genero")


# 2. Executa a Query SQL
# A query calcula a Receita Total (sum(revenue_usd)) e o ROI Médio (avg(ROI)) por Gênero.
df_analise_genero = spark.sql("""
    SELECT
        DG.nome_genero,
        COUNT(F.id_movie) AS total_filmes,
        ROUND(SUM(F.revenue_usd), 0) AS faturamento_total,
        ROUND(AVG(F.ROI), 4) AS roi_medio
    FROM fato F
    INNER JOIN ponte_genero PG ON F.id_movie = PG.id_movie
    INNER JOIN dim_genero DG ON PG.id_genero = DG.id_genero
    -- Filtra apenas filmes com dados financeiros válidos para ROI/Faturamento
    WHERE F.budget_usd > 0 AND F.revenue_usd > 0
    GROUP BY 1
    ORDER BY faturamento_total DESC
""")

# 3. Exibe os Resultados
print("\n--- 💰 Gêneros com Maior Faturamento e ROI Médio ---")
df_analise_genero.show(truncate=False)

# Resposta Final para o MVP:
df_maior_faturamento = df_analise_genero.orderBy(col("faturamento_total").desc()).limit(1).collect()[0]
df_maior_roi = df_analise_genero.orderBy(col("roi_medio").desc()).limit(1).collect()[0]

print("\n--- Resumo ---")
print(f"Gênero com MAIOR Faturamento Total: {df_maior_faturamento['nome_genero']} (US$ {df_maior_faturamento['faturamento_total']:,})")
print(f"Gênero com MAIOR ROI Médio: {df_maior_roi['nome_genero']} (ROI: {df_maior_roi['roi_medio']})")

# Limpa as views temporárias
spark.catalog.dropTempView("fato")
spark.catalog.dropTempView("dim_genero")
spark.catalog.dropTempView("ponte_genero")

# COMMAND ----------

from pyspark.sql.functions import col, explode, from_json, lit
from pyspark.sql.types import ArrayType, StringType, StructType, StructField, IntegerType

# Leitura das tabelas necessárias
df_credits = spark.table("default.credits") 
df_dim_pessoa = spark.table("dim_pessoa")
df_links = spark.table("default.links") 

# Definir Esquemas JSON (apenas para as strings JSON originais)
person_schema_crew = ArrayType(StructType([StructField("id", IntegerType(), True), StructField("job", StringType(), True)]))
person_schema_cast = ArrayType(StructType([StructField("id", IntegerType(), True), StructField("character", StringType(), True)]))

# --- 1. Processamento e Explode do CAST (Atores) e CREW (Diretores) ---

# Processar CREW (Diretores)
df_crew = df_credits.select(
    col("id").alias("tmdbId"),
    explode(from_json(col("crew"), person_schema_crew)).alias("person_info")
).select(
    col("tmdbId"),
    col("person_info.id").alias("id_tmdb"),
    col("person_info.job").alias("funcao")
).filter(col("funcao") == "Director") # Filtra apenas Diretores

# Processar CAST (Atores)
df_cast = df_credits.select(
    col("id").alias("tmdbId"),
    explode(from_json(col("cast"), person_schema_cast)).alias("person_info")
).select(
    col("tmdbId"),
    col("person_info.id").alias("id_tmdb"),
    lit("Actor").alias("funcao") # Define a função como Actor/Actress
).filter(col("id_tmdb").isNotNull()) 

# 2. União dos Resultados e Filtro
df_pessoa_unificada = df_crew.select("tmdbId", "id_tmdb", "funcao").union(
    df_cast.select("tmdbId", "id_tmdb", "funcao")
).distinct()

# 3. Junção final para obter a CHAVE ID_MOVIE e a CHAVE DIM_PESSOA
df_ponte_final = df_pessoa_unificada.join(
    df_links.withColumnRenamed("movieId", "id_movie"), # Renomeia a chave no links para facilitar
    df_pessoa_unificada["tmdbId"] == df_links["tmdbId"],
    "inner"
).join(
    df_dim_pessoa,
    df_pessoa_unificada["id_tmdb"] == df_dim_pessoa["id_pessoa_tmdb"],
    "inner"
).select(
    col("id_movie"), 
    col("id_pessoa"), # Chave da Dimensão
    col("funcao") 
).distinct()

# 4. Carga (L): Salvar a Tabela Ponte
df_ponte_final.write.format("delta").mode("overwrite").saveAsTable("fato_dim_pessoa_ponte")

print("\n✅ Célula 10: Tabela Ponte Pessoa (Fato_Dim_Pessoa_Ponte) criada e salva.")
display(df_ponte_final.limit(5))

# COMMAND ----------

from pyspark.sql.functions import round, avg, col, count, sum

# 1. Cria Views Temporárias para o SQL
# Lendo as tabelas salvas no Delta Lake
spark.table("fato_desempenho_filme").createOrReplaceTempView("fato")
spark.table("dim_pessoa").createOrReplaceTempView("dim_pessoa")
spark.table("fato_dim_pessoa_ponte").createOrReplaceTempView("ponte_pessoa")

# 2. Query SQL para calcular ROI por Pessoa e Função
# Filtramos por budget > 0 e exigimos um mínimo de 5 filmes para resultados relevantes.
df_analise_pessoa = spark.sql("""
    SELECT
        DP.nome_pessoa,
        PP.funcao,
        COUNT(F.id_movie) AS total_filmes,
        ROUND(AVG(F.ROI), 4) AS roi_medio
    FROM fato F
    INNER JOIN ponte_pessoa PP ON F.id_movie = PP.id_movie
    INNER JOIN dim_pessoa DP ON PP.id_pessoa = DP.id_pessoa
    
    -- Filtra apenas filmes com dados financeiros válidos para o cálculo do ROI
    WHERE F.budget_usd > 0 AND F.ROI IS NOT NULL
    GROUP BY 1, 2
    HAVING COUNT(F.id_movie) >= 5 
    ORDER BY roi_medio DESC
""")

# 3. Exibe Resultados
print("\n--- 🌟 Análise: Pessoas (Diretores/Atores) com Maior ROI Médio (Mínimo de 5 Filmes) ---")
df_analise_pessoa.show(10, truncate=False)

# Resumo por Função (Diretores com melhor performance)
print("\n--- Resumo de TOP 3 Diretores (ROI) ---")
df_diretores = df_analise_pessoa.filter(col("funcao") == "Director").orderBy(col("roi_medio").desc())
df_diretores.show(3, truncate=False)

print("\n--- Resumo de TOP 3 Atores/Atrizes (ROI) ---")
df_atores = df_analise_pessoa.filter(col("funcao").isin("Actor", "Actress")).orderBy(col("roi_medio").desc())
df_atores.show(3, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import round, avg, col, count, sum

# 1. Cria Views Temporárias para o SQL
# Lendo as tabelas salvas no Delta Lake
spark.table("fato_desempenho_filme").createOrReplaceTempView("fato")
spark.table("dim_pessoa").createOrReplaceTempView("dim_pessoa")
spark.table("fato_dim_pessoa_ponte").createOrReplaceTempView("ponte_pessoa")

# 2. Query SQL para calcular ROI por Pessoa e Função
# Filtramos por budget > 0 e exigimos um mínimo de 5 filmes para resultados relevantes.
df_analise_pessoa = spark.sql("""
    SELECT
        DP.nome_pessoa,
        PP.funcao,
        COUNT(F.id_movie) AS total_filmes,
        ROUND(AVG(F.ROI), 4) AS roi_medio
    FROM fato F
    INNER JOIN ponte_pessoa PP ON F.id_movie = PP.id_movie
    INNER JOIN dim_pessoa DP ON PP.id_pessoa = DP.id_pessoa
    
    -- Filtra apenas filmes com dados financeiros válidos para o cálculo do ROI
    WHERE F.budget_usd > 0 AND F.ROI IS NOT NULL
    GROUP BY 1, 2
    HAVING COUNT(F.id_movie) >= 5 
    ORDER BY roi_medio DESC
""")

# 3. Exibe Resultados
print("\n--- 🌟 Análise: Pessoas (Diretores/Atores) com Maior ROI Médio (Mínimo de 5 Filmes) ---")
df_analise_pessoa.show(10, truncate=False)

# Resumo por Função (Diretores com melhor performance)
print("\n--- Resumo de TOP 3 Diretores (ROI) ---")
df_diretores = df_analise_pessoa.filter(col("funcao") == "Director").orderBy(col("roi_medio").desc())
df_diretores.show(3, truncate=False)

print("\n--- Resumo de TOP 3 Atores/Atrizes (ROI) ---")
df_atores = df_analise_pessoa.filter(col("funcao").isin("Actor", "Actress")).orderBy(col("roi_medio").desc())
df_atores.show(3, truncate=False)