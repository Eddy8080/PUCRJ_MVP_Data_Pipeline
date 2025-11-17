📝 Autoavaliação do Projeto MVP
Esta seção resume o atingimento dos objetivos, as dificuldades encontradas durante a execução do pipeline de dados e as propostas de trabalhos futuros para enriquecer a solução.
1. Atingimento dos Objetivos Delineados
O objetivo principal, que era construir um pipeline de dados utilizando tecnologias na nuvem (Databricks) para modelar e analisar o sucesso de filmes, foi integralmente atingido.
•	Pipeline Completo: As cinco etapas (Busca, Coleta, Modelagem, Carga e Análise) foram concluídas, culminando em um Esquema Estrela funcional, composto pela tabela Fato_Desempenho_Filme e as dimensões Dim_Tempo, Dim_Genero e Dim_Pessoa.
•	Métricas de Negócio: A métrica chave ROI (Retorno sobre Investimento) foi calculada com sucesso, sendo utilizada para responder às perguntas de negócio.
•	Respostas Finais: Todas as perguntas propostas foram respondidas tecnicamente através de consultas em Spark SQL, identificando o gênero mais lucrativo (Adventure) e as pessoas (atores/diretores) ligadas ao maior ROI.
2. Dificuldades Encontradas na Execução
As principais dificuldades foram técnicas e de qualidade de dados:
•	Qualidade de Dados Brutos: A dificuldade mais significativa foi o tratamento da coluna de dados financeiros (budget) no arquivo movies_metadata.csv, que continha valores de string malformada ('1995-01-01') e causou o erro [CAST_INVALID_INPUT]. A solução exigiu a limpeza cirúrgica dos dados no Google Colab, uma etapa de pré-processamento fora da plataforma principal.
•	Ambiguidade do PySpark: O ambiente Serverless da Databricks Community Edition apresentou um erro persistente de ambiguidade de coluna ([CANNOT_RESOLVE_DATAFRAME_COLUMN]), forçando a renomeação da chave principal (imdbId para id_movie) e a criação de views temporárias para limpar o cache de metadados do Spark.
•	Restrições do Ambiente: A indisponibilidade de funções modernas, como try_cast, e a limitação de 2GB para upload exigiram soluções de chunking e workarounds complexos.
3. Trabalhos Futuros para Enriquecer a Solução
Para transformar este MVP em um projeto de portfólio de produção:
•	Tratamento de Outliers (Análise de Qualidade): É essencial implementar um filtro robusto para identificar e neutralizar os outliers de ROI (valores extremos acima de 1.000.000%), que distorcem a média e a análise real de lucratividade.
•	Enriquecimento da Dim_Pessoa: Integrar o arquivo name.basics.tsv do IMDB (que contém datas de nascimento/morte e profissões primárias) para enriquecer a Dim_Pessoa, permitindo análises por idade ou tempo de carreira.
•	Visualização de Informação: Conectar o Delta Lake (as tabelas finais) a uma ferramenta de BI (como Tableau ou Power BI) para criar dashboards interativos, visualizando os resultados do ROI por Gênero e Ano.


