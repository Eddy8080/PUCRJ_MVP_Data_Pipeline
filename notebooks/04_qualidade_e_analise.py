# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # 📊 Etapa 4: Qualidade de Dados & Análise de Negócio
# MAGIC **MVP - Pipeline de Dados na Nuvem (PUC-Rio)**
# MAGIC 
# MAGIC Este notebook está dividido em duas partes fundamentais:
# MAGIC 1. **Auditoria e Qualidade de Dados (5 Dimensões)**: Avaliação rigorosa de Completude, Consistência, Unicidade, Acurácia e Tratamento de Outliers.
# MAGIC 2. **Análise de Negócio**: Execução de consultas Spark SQL e PySpark para responder detalhadamente às perguntas estratégicas levantadas no objetivo.

# COMMAND ----------
from pyspark.sql.functions import (
    col, sum, count, when, isnull, round, avg, min, max, stddev, percentile_approx, desc, asc
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 🧪 PARTE 1: Auditoria de Qualidade de Dados (5 Dimensões)

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1.1 Completude e Integridade de Chaves na Tabela Fato

# COMMAND ----------
df_fato = spark.table("fato_desempenho_filme")
total_filmes = df_fato.count()

print(f"Total de Filmes na Tabela Fato: {total_filmes:,}")

df_completude = df_fato.agg(
    count(when(isnull(col("id_filme")), True)).alias("nulos_id_filme"),
    count(when(isnull(col("titulo")), True)).alias("nulos_titulo"),
    count(when(isnull(col("id_tempo")), True)).alias("nulos_id_tempo"),
    count(when(col("orcamento_usd") == 0, True)).alias("zeros_orcamento"),
    count(when(col("receita_usd") == 0, True)).alias("zeros_receita"),
    count(when(col("roi").isNotNull(), True)).alias("filmes_com_roi_calculavel"),
    round(count(when(col("orcamento_usd") > 0, True)) / total_filmes * 100, 2).alias("perc_filmes_com_orcamento")
)

display(df_completude)

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1.2 Unicidade (Duplicatas em Dimensões e Fatos)

# COMMAND ----------
df_dup_fato = df_fato.groupBy("id_filme").count().filter(col("count") > 1)
df_dup_genero = spark.table("dim_genero").groupBy("id_genero_tmdb").count().filter(col("count") > 1)
df_dup_pessoa = spark.table("dim_pessoa").groupBy("id_pessoa_tmdb", "funcao").count().filter(col("count") > 1)

print(f"Duplicatas na Fato (id_filme): {df_dup_fato.count()}")
print(f"Duplicatas na Dim_Genero: {df_dup_genero.count()}")
print(f"Duplicatas na Dim_Pessoa: {df_dup_pessoa.count()}")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1.3 Análise e Tratamento de Outliers (Métrica de ROI)

# COMMAND ----------
# MAGIC %md
# MAGIC *Justificativa Técnica*: Alguns filmes independentes possuem orçamentos simbólicos informados (ex: US$ 10 a US$ 1.000) e faturamentos de milhões, gerando ROIs artificiais acima de 1.000.000%. Para análises de negócios realistas, estabelecemos critérios de corte (orçamento > US$ 100.000) e comparamos a média tradicional com a mediana e percentis.

# COMMAND ----------
df_stats_roi = df_fato.filter(col("orcamento_usd") >= 100000).agg(
    min("roi").alias("roi_minimo"),
    round(percentile_approx("roi", 0.25), 4).alias("roi_p25"),
    round(percentile_approx("roi", 0.50), 4).alias("roi_mediana"),
    round(percentile_approx("roi", 0.75), 4).alias("roi_p75"),
    round(percentile_approx("roi", 0.95), 4).alias("roi_p95"),
    round(max("roi"), 4).alias("roi_maximo"),
    round(avg("roi"), 4).alias("roi_medio_tratado")
)

print("Distribuição Estatística do ROI (Filmes com Orçamento >= US$ 100k):")
display(df_stats_roi)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 📈 PARTE 2: Análise de Negócio e Resposta às Perguntas

# COMMAND ----------
# Registra Views Temporárias para Execução de Consultas SQL Otimizadas
spark.table("fato_desempenho_filme").createOrReplaceTempView("fato")
spark.table("dim_genero").createOrReplaceTempView("dim_genero")
spark.table("fato_dim_genero_ponte").createOrReplaceTempView("ponte_genero")
spark.table("dim_pessoa").createOrReplaceTempView("dim_pessoa")
spark.table("fato_dim_pessoa_ponte").createOrReplaceTempView("ponte_pessoa")
spark.table("dim_tempo").createOrReplaceTempView("dim_tempo")

# COMMAND ----------
# MAGIC %md
# MAGIC ### ❓ Pergunta 1: Qual gênero cinematográfico apresenta o maior faturamento acumulado e qual apresenta o maior ROI médio?

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT
# MAGIC     dg.nome_genero AS genero,
# MAGIC     COUNT(f.id_filme) AS total_filmes_analisados,
# MAGIC     ROUND(SUM(f.receita_usd) / 1000000, 2) AS receita_total_milhoes_usd,
# MAGIC     ROUND(SUM(f.lucro_usd) / 1000000, 2) AS lucro_total_milhoes_usd,
# MAGIC     ROUND(AVG(f.roi), 2) AS roi_medio_geral,
# MAGIC     -- ROI filtrado para mitigar distorções de micro-orçamentos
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
# MAGIC ### ❓ Pergunta 2: Quais diretores e atores entregam o maior ROI médio e maior bilheteria acumulada? (Mínimo de 5 filmes)

# COMMAND ----------
# MAGIC %sql
# MAGIC -- TOP 10 DIRETORES POR ROI MÉDIO (Com no mínimo 5 filmes lançados)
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
# MAGIC HAVING COUNT(f.id_filme) >= 5
# MAGIC ORDER BY roi_medio DESC
# MAGIC LIMIT 10;

# COMMAND ----------
# MAGIC %sql
# MAGIC -- TOP 10 ATORES POR BILHETERIA ACUMULADA (Com no mínimo 5 filmes lançados)
# MAGIC SELECT
# MAGIC     dp.nome_pessoa AS ator,
# MAGIC     COUNT(f.id_filme) AS total_filmes,
# MAGIC     ROUND(SUM(f.receita_usd) / 1000000, 2) AS bilheteria_total_milhoes_usd,
# MAGIC     ROUND(AVG(f.roi), 2) AS roi_medio,
# MAGIC     ROUND(AVG(f.nota_media_tmdb), 2) AS nota_media_tmdb
# MAGIC FROM fato f
# MAGIC INNER JOIN ponte_pessoa pp ON f.id_filme = pp.id_tmdb
# MAGIC INNER JOIN dim_pessoa dp ON pp.id_pessoa = dp.id_pessoa
# MAGIC WHERE pp.funcao = 'Actor' AND f.orcamento_usd > 0 AND f.receita_usd > 0
# MAGIC GROUP BY dp.nome_pessoa
# MAGIC HAVING COUNT(f.id_filme) >= 5
# MAGIC ORDER BY bilheteria_total_milhoes_usd DESC
# MAGIC LIMIT 10;

# COMMAND ----------
# MAGIC %md
# MAGIC ### ❓ Pergunta 3: Como o volume de lançamentos, custos médios e lucratividade evoluíram por década?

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
# MAGIC ### ❓ Pergunta 4: Filmes de maior orçamento recebem melhores avaliações do público e dos críticos?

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
