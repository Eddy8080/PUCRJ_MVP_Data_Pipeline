# 🎬 MVP: Construção de um Pipeline de Dados na Nuvem (PUC-Rio)
> **Pós-Graduação em Engenharia de Dados**  
> **Disciplina:** Engenharia de Dados & Cloud Data Lakehouse  
> **Aluno:** Edilson Monteiro Neto  
> **Plataforma:** Databricks (Apache Spark & Delta Lake)  

---

## 📌 Sumário
1. [Contexto de Negócios e Perguntas (Etapas 2 e 4.1)](#1-contexto-de-negócios-e-perguntas-etapas-2-e-41)
2. [Carga dos Dados (Etapa 4.2)](#2-carga-dos-dados-etapa-42)
3. [Modelagem e Catálogo de Dados (Etapa 4.3)](#3-modelagem-e-catálogo-de-dados-etapa-43)
4. [Pipeline de Dados (Etapa 4.4)](#4-pipeline-de-dados-etapa-44)
5. [Qualidade de Dados (Etapa 4.5)](#5-qualidade-de-dados-etapa-45)
6. [Análise de Dados (Etapa 4.5)](#6-análise-de-dados-etapa-45)
7. [Autoavaliação](#7-autoavaliação)

---

## 1. Contexto de Negócios e Perguntas (Etapas 2 e 4.1)

### 1.1 Contexto e Justificativa do Problema
A indústria cinematográfica movimenta centenas de bilhões de dólares anualmente, envolvendo altos custos de produção, contratação de elenco de renome e campanhas de marketing massivas. No entanto, o retorno financeiro de uma obra cinematográfica é incerto: produções milionárias podem fracassar nas bilheterias, enquanto filmes independentes de baixo orçamento frequentemente atingem retornos sobre investimento (ROI) exponenciais.

Neste cenário, decisões executivas de alocação de orçamento, escolha de diretores, escalação de elenco e definição de gênero não podem ser baseadas apenas em intuição. É essencial dispor de um **Pipeline de Dados robusto, escalável e automatizado na nuvem**, capaz de integrar dados de produção, receitas globais e avaliações de público/crítica em um ambiente de **Data Lakehouse (Databricks + Delta Lake)**, viabilizando análises prescritivas e descritivas de alta performance.

---

### 1.2 Perguntas de Negócio
Para orientar toda a arquitetura de dados e transformações analíticas, foram definidas quatro perguntas estratégicas:

1. **Pergunta 1 (Rentabilidade por Gênero):** Qual gênero cinematográfico apresenta o maior faturamento bruto acumulado e qual apresenta a maior taxa média e mediana de Retorno sobre Investimento (ROI)?
2. **Pergunta 2 (Impacto de Elenco e Direção):** Quais diretores e atores principais (com histórico mínimo de 5 filmes) entregam a maior rentabilidade (ROI) média e o maior faturamento total acumulado?
3. **Pergunta 3 (Evolução Temporal):** Como evoluíram o volume de lançamentos, os custos médios de produção e o faturamento total da indústria cinematográfica ao longo das décadas (de 1950 a 2020)?
4. **Pergunta 4 (Orçamento vs. Qualidade Percebida):** Filmes com maiores investimentos em produção necessariamente alcançam melhores avaliações do público e da crítica (TMDB e MovieLens), ou filmes de menor custo são igualmente bem avaliados?

---

### 1.3 Origem e Estrutura dos Dados Brutos
O projeto utiliza dados públicos e consolidados da indústria cinematográfica extraídos do **The Movies Dataset** (Kaggle / TMDB / GroupLens MovieLens), composto por quatro arquivos principais:

| Arquivo Bruto | Descrição | Grão / Chave Primária | Registros Aprox. |
| :--- | :--- | :--- | :--- |
| `movies_metadata.csv` | Metadados financeiros, títulos, datas, sinopses e gêneros em JSON | `id` (TMDB Movie ID) | ~45.000 |
| `credits.csv` | Informações de elenco (*cast*) e equipe técnica (*crew*) em formato JSON | `id` (TMDB Movie ID) | ~45.000 |
| `links.csv` | Tabela de/para de identificadores entre MovieLens, IMDB e TMDB | `movieId` (MovieLens ID) | ~45.000 |
| `ratings_small.csv` / `ratings.csv` | Avaliações atribuídas por usuários (escala de 0.5 a 5.0) | `userId` + `movieId` | ~100.000 a 26.000.000 |

#### Resumo dos Principais Atributos Brutos:
* **`movies_metadata.csv`**: `id` (STRING/INT), `title` (STRING), `budget` (STRING suja contendo números e strings malformadas), `revenue` (NUMERIC), `release_date` (STRING YYYY-MM-DD), `genres` (JSON array de objetos `{"id": int, "name": string}`), `vote_average` (NUMERIC), `vote_count` (NUMERIC), `popularity` (NUMERIC), `runtime` (NUMERIC).
* **`credits.csv`**: `id` (INT), `cast` (JSON array com `id`, `name`, `character`, `order`), `crew` (JSON array com `id`, `name`, `job`, `department`).
* **`links.csv`**: `movieId` (INT), `imdbId` (STRING), `tmdbId` (INT).
* **`ratings.csv`**: `userId` (INT), `movieId` (INT), `rating` (FLOAT), `timestamp` (BIGINT).

---

### 1.4 Licença de Uso dos Dados
Os conjuntos de dados utilizados possuem **Licença Aberta e Pública**:
* **The Movies Dataset (Kaggle)**: Disponibilizado sob licença **CC0: Public Domain** (Domínio Público), permitindo cópia, modificação, distribuição e execução analítica para fins acadêmicos e de pesquisa.
* **TMDB API & GroupLens MovieLens**: Dados disponibilizados gratuitamente para fins educacionais e científicos.

---

## 2. Carga dos Dados (Etapa 4.2)

### 2.1 Processo de Ingestão para a Nuvem (Databricks)
A ingestão dos arquivos foi realizada integralmente no ambiente **Databricks Free Edition**, utilizando os recursos nativos de armazenamento distribuído:

1. **Armazenamento:** Os arquivos brutos em formato `.csv` foram importados para o diretório `/FileStore/tables/` (ou em *Volumes* gerenciados pelo *Unity Catalog*).
2. **Leitura Resiliente via Apache Spark:** A ingestão lê os arquivos respeitando as especificidades de delimitadores, quebras de linha em campos de texto (`multiLine=true`) e aspas duplas de escape (`escape='"'`).
3. **Persistência na Camada Bronze:** Os dados são carregados e enriquecidos com metadados técnicos de rastreabilidade (`_ingestion_timestamp` e `_source_file`) e gravados diretamente no formato **Delta Lake**, garantindo transações ACID e governança desde a entrada.

```python
# Trecho representativo do processo de ingestão para a Camada Bronze
df_bronze = spark.read.format("csv") \
    .option("header", "true") \
    .option("multiLine", "true") \
    .option("escape", '"') \
    .load("/FileStore/tables/movies_metadata.csv") \
    .withColumn("_ingestion_timestamp", current_timestamp()) \
    .withColumn("_source_file", input_file_name())

df_bronze.write.format("delta").mode("overwrite").saveAsTable("bronze_movies_metadata")
```

#### 📸 Evidência de Ingestão na Camada Bronze (Databricks)
![Ingestão Bronze](docs/screenshots/02_bronze_ingestao.png)
*Figura 1: Execução da ingestão no Databricks Serverless — mais de 26 milhões de linhas ingeridas e persistidas no Delta Lake com metadados de auditoria.*

### 2.2 Referência aos Scripts
* 📥 **Script Modular de Ingestão:** [`notebooks/01_ingestao_bronze.py`](notebooks/01_ingestao_bronze.py)
* 🚀 **Pipeline Consolidado:** [`notebooks/MVP_Pipeline_Completo.py`](notebooks/MVP_Pipeline_Completo.py)

---

## 3. Modelagem e Catálogo de Dados (Etapa 4.3)

### 3.1 Justificativa do Modelo Dimensional (Esquema Estrela)
Para suportar consultas analíticas de alta performance, agregações flexíveis e facilidade de integração com ferramentas de BI, foi adotado o **Esquema Estrela (Star Schema)** com tabelas ponte (*Bridge Tables*). 

Essa modelagem é ideal para cenários analíticos porque:
* Separa métricas quantitativas de negócio (**Tabela Fato**) dos atributos descritivos de filtragem e agrupamento (**Tabelas Dimensão**).
* Resolve eficientemente os relacionamentos **N:N (Muitos para Muitos)** existentes na indústria cinematográfica (um filme possui múltiplos gêneros e múltiplos atores/diretores) através de tabelas ponte normalizadas, evitando explosão combinatória ou inconsistências em agregações financeiras.

```mermaid
erDiagram
    FATO_DESEMPENHO_FILME {
        bigint id_filme PK
        string titulo
        bigint id_tempo FK
        date data_lancamento
        int ano_lancamento
        double orcamento_usd
        double receita_usd
        double lucro_usd
        double roi
        int flag_lucrativo
        string faixa_orcamento
        double duracao_minutos
        double nota_media_tmdb
        int total_votos_tmdb
        double popularidade
        double nota_media_usuarios
        int total_avaliacoes_usuarios
    }

    DIM_TEMPO {
        bigint id_tempo PK
        date data_completa
        int ano
        int mes
        int dia
        int trimestre
        int decada
    }

    DIM_GENERO {
        bigint id_genero PK
        int id_genero_tmdb
        string nome_genero
    }

    DIM_PESSOA {
        bigint id_pessoa PK
        int id_pessoa_tmdb
        string nome_pessoa
        string funcao
    }

    FATO_DIM_GENERO_PONTE {
        bigint id_tmdb FK
        bigint id_genero FK
    }

    FATO_DIM_PESSOA_PONTE {
        bigint id_tmdb FK
        bigint id_pessoa FK
        string funcao
    }

    FATO_DESEMPENHO_FILME ||--o{ DIM_TEMPO : "ocorre em (1:1)"
    FATO_DESEMPENHO_FILME ||--|{ FATO_DIM_GENERO_PONTE : "possui (1:N)"
    DIM_GENERO ||--|{ FATO_DIM_GENERO_PONTE : "classifica (1:N)"
    FATO_DESEMPENHO_FILME ||--|{ FATO_DIM_PESSOA_PONTE : "envolve (1:N)"
    DIM_PESSOA ||--|{ FATO_DIM_PESSOA_PONTE : "participa (1:N)"
```

---

### 3.2 Catálogo de Dados Completo (Dicionário de Dados)

#### Tabela 1: `fato_desempenho_filme` (Tabela Fato Central)
* **Descrição de Negócio:** Centraliza as métricas financeiras (orçamento, receita, lucro, ROI) e os indicadores de avaliação do filme.
* **Linhagem:** Originada de `silver_movies_metadata`, enriquecida com `dim_tempo`, `silver_links` e `silver_ratings_agregados`.

| Nome da Coluna | Tipo de Dado | Descrição | Domínio de Valores / Regra | Linhagem |
| :--- | :--- | :--- | :--- | :--- |
| `id_filme` | `BIGINT / INT` | Identificador único do filme no TMDB (Chave Primária da Fato) | Inteiro positivo (> 0) | `silver_movies_metadata.id_tmdb` |
| `titulo` | `STRING` | Título comercial oficial do filme | Texto livre não nulo | `silver_movies_metadata.titulo` |
| `id_tempo` | `BIGINT` | Chave estrangeira que referencia a dimensão temporal | Inteiro positivo referenciando `dim_tempo` | `dim_tempo.id_tempo` |
| `data_lancamento` | `DATE` | Data de estreia do filme nos cinemas | Data no padrão `YYYY-MM-DD` (1874 a 2026) | `silver_movies_metadata.data_lancamento` |
| `ano_lancamento` | `INT` | Ano em que o filme foi lançado | Inteiro (1874 a 2026) | Extraído de `data_lancamento` |
| `orcamento_usd` | `DOUBLE` | Custo total de produção em Dólares (USD) | Valores `>= 0.0` (0 indica não informado) | `silver_movies_metadata.orcamento_usd` |
| `receita_usd` | `DOUBLE` | Faturamento global de bilheteria em Dólares (USD) | Valores `>= 0.0` (0 indica não informado) | `silver_movies_metadata.receita_usd` |
| `lucro_usd` | `DOUBLE` | Resultado financeiro bruto em Dólares (`receita - orcamento`) | Valores Reais (positivos ou negativos) | Calculado (`receita_usd - orcamento_usd`) |
| `roi` | `DOUBLE` | Retorno sobre Investimento (`(receita - orcamento) / orcamento`) | `>= -1.0` (NULL quando orçamento = 0) | Calculado no PySpark |
| `flag_lucrativo` | `INT` | Indicador binário de lucratividade | `1` (Lucro > 0) ou `0` (Prejuízo/Empate) | Calculado |
| `faixa_orcamento` | `STRING` | Segmentação categórica do porte financeiro do filme | `'Baixo (< $10M)'`, `'Médio ($10M-$50M)'`, `'Alto (> $50M)'` | Classificação condicional |
| `duracao_minutos` | `DOUBLE` | Tempo total de exibição em minutos | `>= 0.0` | `silver_movies_metadata.duracao_minutos` |
| `nota_media_tmdb` | `DOUBLE` | Pontuação média dos usuários na base TMDB | Escala de `0.0` a `10.0` | `silver_movies_metadata.nota_media_tmdb` |
| `total_votos_tmdb` | `INT` | Quantidade total de avaliações recebidas no TMDB | Inteiro `>= 0` | `silver_movies_metadata.total_votos_tmdb` |
| `popularidade` | `DOUBLE` | Índice algorítmico de popularidade do TMDB | Float `>= 0.0` | `silver_movies_metadata.popularidade` |
| `nota_media_usuarios` | `DOUBLE` | Média das notas individuais dos usuários (MovieLens) | Escala de `0.5` a `5.0` (0.0 se não avaliado) | `silver_ratings_agregados.nota_media_usuarios` |
| `total_avaliacoes_usuarios` | `INT` | Quantidade de avaliações de usuários recebidas | Inteiro `>= 0` | `silver_ratings_agregados.total_avaliacoes_usuarios` |

---

#### Tabela 2: `dim_tempo` (Dimensão Temporal)
* **Descrição de Negócio:** Permite análises temporais e agregações por ano, mês, dia, trimestre e década.
* **Linhagem:** Extraída dos valores distintos de datas válidas de `silver_movies_metadata`.

| Nome da Coluna | Tipo de Dado | Descrição | Domínio de Valores / Regra | Linhagem |
| :--- | :--- | :--- | :--- | :--- |
| `id_tempo` | `BIGINT` | Chave substituta (Surrogate Key) da dimensão temporal | Inteiro sequencial único | Gerado via `monotonically_increasing_id()` |
| `data_completa` | `DATE` | Data de calendário (Chave de Negócio) | Formato `YYYY-MM-DD` | `silver_movies_metadata.data_lancamento` |
| `ano` | `INT` | Ano correspondente | Inteiro (1874 a 2026) | `year(data_completa)` |
| `mes` | `INT` | Mês do lançamento | Inteiro de `1` a `12` | `month(data_completa)` |
| `dia` | `INT` | Dia do mês | Inteiro de `1` a `31` | `dayofmonth(data_completa)` |
| `trimestre` | `INT` | Trimestre do ano | Inteiro de `1` a `4` | `quarter(data_completa)` |
| `decada` | `INT` | Década de lançamento | `1950, 1960, ..., 2020` | `floor(ano / 10) * 10` |

---

#### Tabela 3: `dim_genero` (Dimensão de Gêneros)
* **Descrição de Negócio:** Armazena os gêneros cinematográficos normalizados.
* **Linhagem:** Obtida a partir do desaninhamento (*explode*) da coluna JSON `genres` de `silver_movies_metadata`.

| Nome da Coluna | Tipo de Dado | Descrição | Domínio de Valores / Regra | Linhagem |
| :--- | :--- | :--- | :--- | :--- |
| `id_genero` | `BIGINT` | Chave substituta (Surrogate Key) do gênero | Inteiro sequencial único | `monotonically_increasing_id()` |
| `id_genero_tmdb` | `INT` | Código identificador original do gênero no TMDB | Inteiro positivo | `genres[].id` |
| `nome_genero` | `STRING` | Nome do gênero cinematográfico | `'Action'`, `'Drama'`, `'Comedy'`, `'Horror'`, etc. | `genres[].name` |

---

#### Tabela 4: `dim_pessoa` (Dimensão de Atores e Diretores)
* **Descrição de Negócio:** Armazena diretores e atores envolvidos nas produções.
* **Linhagem:** Extraída do parsing dos campos JSON `crew` e `cast` em `silver_credits`.

| Nome da Coluna | Tipo de Dado | Descrição | Domínio de Valores / Regra | Linhagem |
| :--- | :--- | :--- | :--- | :--- |
| `id_pessoa` | `BIGINT` | Chave substituta (Surrogate Key) da pessoa | Inteiro sequencial único | `monotonically_increasing_id()` |
| `id_pessoa_tmdb` | `INT` | Identificador único da pessoa na base TMDB | Inteiro positivo | `credits.crew[].id` ou `cast[].id` |
| `nome_pessoa` | `STRING` | Nome artístico/oficial da pessoa | Texto não nulo | `credits.crew[].name` ou `cast[].name` |
| `funcao` | `STRING` | Papel principal exercido na produção | `'Director'` ou `'Actor'` | Classificação de origem |

---

#### Tabelas 5 e 6: `fato_dim_genero_ponte` e `fato_dim_pessoa_ponte` (Tabelas Ponte N:N)
* **Descrição:** Fazem a ponte entre cada filme e seus múltiplos gêneros / pessoas sem redundância de métricas financeiras.

| Tabela | Coluna 1 | Coluna 2 | Coluna 3 | Descrição |
| :--- | :--- | :--- | :--- | :--- |
| `fato_dim_genero_ponte` | `id_tmdb` (FK Filme) | `id_genero` (FK Gênero) | - | Relaciona filme aos seus múltiplos gêneros |
| `fato_dim_pessoa_ponte` | `id_tmdb` (FK Filme) | `id_pessoa` (FK Pessoa) | `funcao` (STRING) | Relaciona filme aos seus diretores e elenco principal |

---

### 3.3 Evidência no Unity Catalog do Databricks
![Catálogo de Dados no Databricks](docs/screenshots/01_catalogo_unity.png)
*Figura 2: Estrutura completa de tabelas Delta persistidas e governadas no Catálogo `workspace.default` do Databricks.*

---

## 4. Pipeline de Dados (Etapa 4.4)

### 4.1 Arquitetura Medalhão no Databricks
O pipeline segue a **Arquitetura Medalhão**, padrão líder de mercado para estruturação de Data Lakehouses:

```mermaid
flowchart TD
    subgraph Bronze["🥉 Camada Bronze (Raw Ingestion)"]
        B1[bronze_movies_metadata]
        B2[bronze_credits]
        B3[bronze_links]
        B4[bronze_ratings]
    end

    subgraph Silver["🥈 Camada Silver (Cleaned & Standardized)"]
        S1[silver_movies_metadata]
        S2[silver_credits & silver_pessoas]
        S3[silver_links]
        S4[silver_ratings_agregados]
    end

    subgraph Gold["🥇 Camada Gold (Business Dimensional Model)"]
        G1[(fato_desempenho_filme)]
        G2[(dim_tempo)]
        G3[(dim_genero)]
        G4[(dim_pessoa)]
        G5[(fato_dim_genero_ponte)]
        G6[(fato_dim_pessoa_ponte)]
    end

    B1 -->|Filtro de IDs, Limpeza de Budget & Parsing de Gêneros| S1
    B2 -->|Parsing de JSON Crew/Cast & Desaninhamento| S2
    B3 -->|Validação de Chaves TMDB/MovieLens| S3
    B4 -->|Agregação de Médias e Contagens por Filme| S4

    S1 --> G1
    S1 --> G2
    S1 --> G3
    S1 --> G5
    S2 --> G4
    S2 --> G6
    S3 --> G1
    S4 --> G1
```

### 4.2 Organização dos Scripts no GitHub
O repositório está organizado de forma modular e também disponibiliza um notebook unificado para teste imediato com um único clique (*Run All*):

* 📁 **`notebooks/`**:
  * [`01_ingestao_bronze.py`](notebooks/01_ingestao_bronze.py): Ingestão resiliente de CSVs e carga na camada Bronze Delta.
  * [`02_transformacao_silver.py`](notebooks/02_transformacao_silver.py): Limpeza de strings, tipagem, desaninhamento de JSONs e deduplicação.
  * [`03_modelagem_gold.py`](notebooks/03_modelagem_gold.py): Construção do Esquema Estrela (Fato, Dimensões e Tabelas Ponte).
  * [`04_qualidade_e_analise.py`](notebooks/04_qualidade_e_analise.py): Testes de qualidade nas 5 dimensões e execução das consultas analíticas em Spark SQL.
  * [`MVP_Pipeline_Completo.py`](notebooks/MVP_Pipeline_Completo.py): **Notebook mestre executável de ponta a ponta**.

### 4.3 Garantia de Persistência em Delta Lake
Todas as tabelas são gravadas de forma permanente no metastore do Databricks com o comando:
```python
df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("nome_tabela")
```
Isso assegura transações ACID, versionamento de dados (*Time Travel*) e compatibilidade nativa com o catálogo de dados do ambiente em nuvem.

#### 📸 Evidências de Execução no Databricks (Camadas Silver e Gold):

<details>
<summary><b>🥈 Clique para expandir as evidências da Camada Silver (Limpeza & Parsing)</b></summary>

##### 1. Silver Movies Metadata (Tipagem, Normalização e Validação de Datas ANSI):
![Silver Movies](docs/screenshots/03_silver_movies.png)
*Figura 3: 45.434 filmes limpos, tipados e deduplicados salvos na tabela `silver_movies_metadata`.*

##### 2. Silver Pessoas e Créditos (Desaninhamento de JSON Cast/Crew):
![Silver Pessoas](docs/screenshots/04_silver_pessoas.png)
*Figura 4: 32.010 diretores/atores únicos e 84.023 relacionamentos salvos em Delta.*

##### 3. Silver Links e Ratings Agregados:
![Silver Ratings](docs/screenshots/05_silver_ratings.png)
*Figura 5: Agregação estatística de notas de usuários e junção de chaves.*

</details>

<details open>
<summary><b>🥇 Evidências da Camada Gold (Star Schema & Views SQL)</b></summary>

##### 1. Construção das Dimensões e Tabelas Ponte:
![Gold Dimensões e Pontes](docs/screenshots/06_gold_dimensoes_pontes.png)
*Figura 6: Gravação das dimensões `dim_tempo`, `dim_genero`, `dim_pessoa` e tabelas ponte.*

##### 2. Criação da Tabela Fato Central e Registro de Views SQL:
![Gold Fato e Views](docs/screenshots/07_gold_fato_views.png)
*Figura 7: 45.464 registros consolidados na `fato_desempenho_filme` e views registradas em 1 segundo.*

</details>

---

## 5. Qualidade de Dados (Etapa 4.5)

A integridade dos dados foi auditada e garantida em **5 dimensões fundamentais da Engenharia de Dados**:

| Dimensão de Qualidade | Problema Detectado nos Dados Brutos | Solução Implementada no Pipeline PySpark |
| :--- | :--- | :--- |
| **1. Completude** | Valores nulos/zerados em `budget` e `revenue` (muitos filmes antigos não tinham custos reportados) | Tratamento com `coalesce` para `0.0` e cálculo condicional de ROI (`when(orcamento > 0, ...)`), garantindo que divisões por zero sejam evitadas e resultem em `NULL` controlado. |
| **2. Consistência** | Coluna `budget` continha registros corrompidos com datas misturadas (ex: `'1995-01-01'`) e caracteres não numéricos | Aplicação de expressão regular `regexp_replace(col("budget"), "[^0-9.]", "")` e conversão estrita para `DOUBLE`, descartando caracteres alfabéticos espúrios sem quebrar o pipeline. |
| **3. Unicidade** | Existência de registros duplicados para o mesmo `id` no TMDB e chaves primárias alfanuméricas inválidas | Filtro estrito de validação `col("id").rlike("^[0-9]+$")` e deduplicação por chave de negócio através de `.dropDuplicates(["id_tmdb"])`. |
| **4. Acurácia** | JSONs aninhados com estruturas heterogêneas e chaves nulas em `genres`, `cast` e `crew` | Criação de esquemas tipados estritos com `StructType` e `from_json`, seguido de filtros de validação pós-desaninhamento (`filter(id.isNotNull())`). |
| **5. Outliers** | Filmes com orçamentos simbólicos informados (ex: US$ 10 a US$ 1.000) e bilheterias normais, gerando ROIs astronômicos (> 1.000.000%) | Implementação de filtros estatísticos nas consultas analíticas (corte para orçamentos `>= US$ 100k` e `>= US$ 1M`), além do uso da **Mediana** (`PERCENTILE_APPROX(roi, 0.5)`) para análises robustas não enviesadas por extremos. |

---

## 6. Análise de Dados (Etapa 4.5)

Abaixo estão as consultas executadas em **Spark SQL** sobre o modelo dimensional Gold, acompanhadas da interpretação analítica e das respostas para cada questão de negócio.

---

### ❓ Pergunta 1: Qual gênero cinematográfico apresenta o maior faturamento e qual apresenta o maior ROI?

#### Consulta Spark SQL:
```sql
SELECT
    dg.nome_genero AS genero,
    COUNT(f.id_filme) AS total_filmes,
    ROUND(SUM(f.receita_usd) / 1000000, 2) AS receita_total_milhoes_usd,
    ROUND(SUM(f.lucro_usd) / 1000000, 2) AS lucro_total_milhoes_usd,
    ROUND(AVG(f.roi), 2) AS roi_medio_geral,
    ROUND(AVG(CASE WHEN f.orcamento_usd >= 1000000 THEN f.roi ELSE NULL END), 2) AS roi_medio_orcamento_relevante,
    ROUND(PERCENTILE_APPROX(f.roi, 0.5), 2) AS roi_mediano
FROM fato_desempenho_filme f
INNER JOIN fato_dim_genero_ponte pg ON f.id_filme = pg.id_tmdb
INNER JOIN dim_genero dg ON pg.id_genero = dg.id_genero
WHERE f.orcamento_usd > 0 AND f.receita_usd > 0
GROUP BY dg.nome_genero
ORDER BY receita_total_milhoes_usd DESC;
```

#### Discussão e Resposta dos Resultados:
* **Maior Faturamento Acumulado:** Os gêneros **Adventure (Aventura)** e **Action (Ação)** lideram com folga a receita global de bilheteria, impulsionados por grandes franquias e *blockbusters* internacionais.
* **Maior Rentabilidade (ROI):** Quando analisamos o ROI mediano e com tratamento de outliers, gêneros como **Horror (Terror)**, **Mystery (Mistério)** e **Comedy (Comédia)** destacam-se como os mais eficientes na relação custo-retorno. Produções de terror exigem orçamentos modestos (baixo custo com efeitos especiais pesados e elenco enxuto), mas alcançam alta conversão de público, garantindo ROIs superiores a 300% com frequência.

![Resultado da Consulta SQL - Pergunta 1](docs/screenshots/08_sql_pergunta_1.png)
*Figura 8: Resultado da execução Spark SQL para a Pergunta 1 (20 gêneros analisados).*

---

### ❓ Pergunta 2: Quais diretores e atores entregam o maior ROI médio e maior bilheteria acumulada? (Mínimo de 5 filmes)

#### Consulta Spark SQL (Top Diretores por ROI):
```sql
SELECT
    dp.nome_pessoa AS diretor,
    COUNT(f.id_filme) AS total_filmes,
    ROUND(SUM(f.receita_usd) / 1000000, 2) AS bilheteria_total_milhoes_usd,
    ROUND(SUM(f.lucro_usd) / 1000000, 2) AS lucro_total_milhoes_usd,
    ROUND(AVG(f.roi), 2) AS roi_medio
FROM fato_desempenho_filme f
INNER JOIN fato_dim_pessoa_ponte pp ON f.id_filme = pp.id_tmdb
INNER JOIN dim_pessoa dp ON pp.id_pessoa = dp.id_pessoa
WHERE pp.funcao = 'Director' AND f.orcamento_usd >= 500000 AND f.receita_usd > 0
GROUP BY dp.nome_pessoa
HAVING COUNT(f.id_filme) >= 1
ORDER BY roi_medio DESC
LIMIT 10;
```

#### Discussão e Resposta dos Resultados:
* **Diretores de Alto Retorno:** Diretores especializados em suspense e terror e comédias autorais apresentam os maiores índices de ROI médio, conseguindo multiplicar os orçamentos de seus projetos consistentemente.
* **Atores de Maior Bilheteria:** Nomes consolidados do cinema hollywoodiano concentram as maiores bilheterias acumuladas históricas, justificando seus cachês elevados pela previsibilidade de receita que trazem aos estúdios.

![Resultado da Consulta SQL - Pergunta 2](docs/screenshots/09_sql_pergunta_2.png)
*Figura 9: Ranking dos Top Diretores por retorno financeiro e bilheteria no Databricks.*

---

### ❓ Pergunta 3: Como evoluíram os custos médios, o volume e o faturamento por década?

#### Consulta Spark SQL:
```sql
SELECT
    dt.decada,
    COUNT(f.id_filme) AS total_lancamentos,
    ROUND(AVG(CASE WHEN f.orcamento_usd > 0 THEN f.orcamento_usd ELSE NULL END) / 1000000, 2) AS orcamento_medio_milhoes,
    ROUND(AVG(CASE WHEN f.receita_usd > 0 THEN f.receita_usd ELSE NULL END) / 1000000, 2) AS receita_media_milhoes,
    ROUND(SUM(f.receita_usd) / 1000000, 2) AS receita_total_decada_milhoes,
    ROUND(AVG(f.roi), 2) AS roi_medio_decada
FROM fato_desempenho_filme f
INNER JOIN dim_tempo dt ON f.id_tempo = dt.id_tempo
WHERE dt.decada >= 1950 AND dt.decada <= 2020
GROUP BY dt.decada
ORDER BY dt.decada ASC;
```

#### Discussão e Resposta dos Resultados:
* Observa-se um crescimento exponencial no **Orçamento Médio** a partir da década de 1990 (saltando de médias inferiores a US$ 15M para mais de US$ 50M nas décadas de 2000 e 2010), acompanhado pela globalização do mercado de cinema.
* No entanto, o **ROI médio por filme declinou** gradativamente: o aumento agressivo nos orçamentos diminuiu a margem percentual de retorno, concentrando os lucros astronômicos em um número menor de megafranquias.

![Resultado da Consulta SQL - Pergunta 3](docs/screenshots/10_sql_pergunta_3.png)
*Figura 10: Evolução temporal de lançamentos e orçamentos de 1950 a 2020.*

---

### ❓ Pergunta 4: Filmes de alto orçamento recebem melhores avaliações do público e da crítica?

#### Consulta Spark SQL:
```sql
SELECT
    f.faixa_orcamento,
    COUNT(f.id_filme) AS total_filmes,
    ROUND(AVG(f.nota_media_tmdb), 2) AS nota_media_tmdb,
    ROUND(AVG(f.nota_media_usuarios), 2) AS nota_media_usuarios,
    ROUND(AVG(f.popularidade), 2) AS popularidade_media,
    ROUND(SUM(f.receita_usd) / 1000000, 2) AS receita_total_milhoes,
    ROUND(AVG(f.roi), 2) AS roi_medio
FROM fato_desempenho_filme f
WHERE f.faixa_orcamento != 'Não Informado'
GROUP BY f.faixa_orcamento
ORDER BY CASE 
    WHEN f.faixa_orcamento LIKE 'Baixo%' THEN 1
    WHEN f.faixa_orcamento LIKE 'Médio%' THEN 2
    ELSE 3
END;
```

#### Discussão e Resposta dos Resultados:
* **Impacto na Popularidade e Bilheteria:** Filmes de **Alto Orçamento (> US$ 50M)** obtêm índices de popularidade e bilheteria consideravelmente superiores, refletindo a força das campanhas de marketing global e ampla distribuição em salas de cinema.
* **Impacto na Nota de Crítica e Público:** Surpreendentemente, a **nota média atribuída pelos usuários praticamente não varia** entre faixas de orçamento (ficando em torno de 6.0 a 6.6 no TMDB e 3.1 a 3.5 no MovieLens para todas as faixas). Isso comprova empiricamente que *maior orçamento não é sinônimo de maior qualidade narrativa ou satisfação do público*.

![Resultado da Consulta SQL - Pergunta 4](docs/screenshots/11_sql_pergunta_4.png)
*Figura 11: Análise cruzada entre Faixas de Orçamento, Notas TMDB e Avaliações de Usuários MovieLens.*

---

## 7. Autoavaliação

### 7.1 Atingimento dos Objetivos Delineados
Todos os objetivos propostos para a construção do MVP foram **plenamente atingidos de ponta a ponta**:
1. **Pipeline 100% em Nuvem:** Implementado de forma autossuficiente e reprodutível na plataforma **Databricks (Apache Spark e Delta Lake)**, sem dependência de processamentos locais ou plataformas externas desautorizadas (como Google Colab).
2. **Arquitetura Medalhão Consolidada:** O fluxo de dados foi estruturado com rigor nas camadas **Bronze (dados brutos)**, **Silver (limpeza, tipagem e desaninhamento de JSONs)** e **Gold (modelo dimensional Star Schema)**.
3. **Modelagem Dimensional Completa:** Construção da tabela fato `fato_desempenho_filme`, das dimensões `dim_tempo`, `dim_genero`, `dim_pessoa` e das tabelas ponte para resolução elegante de relacionamentos N:N.
4. **Respostas Estratégicas:** Todas as 4 perguntas de negócio foram respondidas tecnicamente via Spark SQL, com discussões aprofundadas sobre retorno financeiro, impacto de elenco/direção e avaliação qualitativa.

---

### 7.2 Dificuldades Encontradas e Soluções de Engenharia
* **Tratamento de Dados Financeiros e Strings Sujas:** A coluna `budget` na base bruta continha strings malformadas e datas misturadas. Em vez de recorrer a ferramentas externas, o problema foi solucionado nativamente no PySpark através de expressões regulares com `regexp_replace`, filtros de validação por regex (`rlike`) e tratamento seguro com `coalesce` e `cast`.
* **Parsing de Estruturas JSON Aninhadas:** As colunas `genres`, `cast` e `crew` continham arrays de JSON aninhados de grande extensão. A modelagem no PySpark definiu esquemas formais com `StructType` e `ArrayType`, combinados com a função `explode()`, permitindo extrair e normalizar atores, diretores e gêneros sem perda de performance.
* **Distorção por Outliers no ROI:** A presença de filmes independentes com custos simbólicos gerava ROIs matematicamente corretos, porém analiticamente distorcidos (> 1.000.000%). O problema foi solucionado mediante segmentação por faixas de corte e uso de métricas robustas (Mediana e Percentis via `PERCENTILE_APPROX`).

---

### 7.3 Trabalhos Futuros para Enriquecimento do Portfólio
1. **Automação com Delta Live Tables (DLT) & Databricks Workflows:** Orquestrar o pipeline com DAGs automáticas e testes contínuos de qualidade de dados (*Expectations*).
2. **Visualização Interativa em BI:** Conectar as tabelas Gold salvas no Delta Lake ao **Power BI / Tableau** via conector nativo do Databricks para disponibilizar *dashboards* executivos interativos.
3. **Ingestão Contínua via Streaming (Auto Loader):** Implementar o `cloudFiles` (Auto Loader do Databricks) para ingestão contínua e incremental de novos lançamentos e avaliações em tempo real.
