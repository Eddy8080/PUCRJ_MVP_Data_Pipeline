MVP: Construção de um Pipeline de Dados na NuvemNovo conteúdo
Seja bem vindo(a)! A proposta desse trabalho é simples na essência, mas rica em aprendizado: você irá construir, do zero, um pipeline de dados funcional na nuvem, passando por todas as etapas que um Engenheiro de Dados enfrenta no dia a dia profissional, desde entender o problema até entregar dados prontos para gerar respostas.



O que é um MVP?

MVP é a sigla para Minimum Viable Product ou Produto Mínimo Viável. O conceito vem do mundo de produto e startups, mas se aplica perfeitamente aqui. A ideia é: em vez de tentar construir algo perfeito, completo e definitivo logo de cara, você constrói a versão mais enxuta possível que já funciona e já entrega valor.



Por que isso importa? Porque no mercado de trabalho, raramente você terá meses para planejar cada detalhe antes de entregar algo. O ciclo real é: construa algo funcional, valide se resolve o problema, aprenda com o resultado, melhore. Tentar fazer tudo de uma vez, o pipeline perfeito, com todas as fontes, todas as transformações, todas as análises, geralmente resulta em nada entregue.

Neste trabalho, o MVP é o seu pipeline de dados de ponta a ponta. Ele não precisa ser perfeito. Ele precisa:

Partir de um problema claro com perguntas definidas
Processo de coleta de dados claro e bem documentado
Armazená-los em um ambiente de nuvem
Transformá-los e modelá-los de forma organizada e documentada
Responder ao menos parte das perguntas traçadas no objetivo
Se ao final você conseguir mostrar esse ciclo funcionando, mesmo que com um conjunto de dados modesto, mesmo que nem todas as perguntas tenham sido respondidas, você terá um MVP. E mais importante: terá vivenciado o fluxo completo que empresas executam diariamente para transformar dados brutos em decisões.



O que será explorado

Ao longo do trabalho, vocês vão passar pelas seguintes etapas, cada uma refletindo uma responsabilidade real da Engenharia de Dados:

Definição de objetivo: Estruturar o problema e formular as perguntas que o pipeline deve responder
Busca e coleta de dados: Encontrar fontes dos dados brutos que apoiem o alcance do objetivo, entender licenças de uso e trazer os dados para a nuvem
Modelagem: Organizar os dados em um modelo que faça sentido para as análises pretendidas, documentando cada campo em um catálogo de dados
Carga (ETL): Construir o pipeline de transformação que leva os dados do estado bruto ao estado pronto para consumo
Análise: Verificar a qualidade dos dados e, finalmente, buscar respostas para as perguntas do objetivo
A plataforma principal de apoio e extremamente recomendável será o Databricks Free Edition (gratuita), mas não há restrição quanto ao uso de outros provedores de nuvem.

O mais valioso deste trabalho não é dominar uma ferramenta específica, ferramentas mudam, surgem novas todo ano. O mais valioso é desenvolver o raciocínio de ponta a ponta: entender por que cada etapa existe, como elas se conectam e quais decisões técnicas cada uma exige. Esse raciocínio é o que diferencia alguém que sabe operar uma ferramenta de alguém que sabe resolver problemas com dados.

1. Fundamentos: Pipeline de Dados e Engenharia
O que é um Pipeline de Dados?
Antes de tudo, vale entender o que você vai construir. Um pipeline de dados é uma sequência de etapas que leva os dados desde sua origem bruta (dado no seu formato original, como em um banco de dados ou um arquivo estático) até um estado em que possam gerar respostas e insights. Pense como uma linha de montagem numa fábrica: a matéria-prima (dados brutos) entra, passa por estações de trabalho (coleta, limpeza, transformação, modelagem) e sai como produto acabado (análises, dashboards, respostas).

Neste trabalho, você vai montar essa "linha de montagem" usando tecnologias de nuvem , ou seja, em vez de rodar tudo na sua máquina local, vai usar servidores remotos acessíveis pela internet.

Referências introdutórias: (recomendados a leitura inicial desses 3 materiais antes de tudo)

- O que é um pipeline de dados? (Artigo da AWS para dá uma noção geral do conceito de pipeline de dados)

- Dados: Um briefing executivo (Artigo no Medium escrito pelo professor Iury Rosal que apresenta um panorama geral de conceitos e terminologias da área de Engenharia de Dados voltado para um público iniciante)

- Computação em Nuvem: Uma Introdução Executiva (Artigo no Medium escrito pelo professor Iury Rosal que introduz de forma sutil o tema de Computação em Nuvem)



Databricks
O Databricks é uma plataforma de dados na nuvem que reúne, num único ambiente, ferramentas para engenharia de dados, análise e machine learning. Ele roda sobre provedores de nuvem (AWS, Azure, GCP) e usa o Apache Spark por baixo dos panos. Apache Spark é um motor de processamento distribuído capaz de lidar com grandes volumes de dados.

Por que usar uma plataforma dessas em vez de rodar scripts no seu computador? Porque na vida real, os volumes de dados ultrapassam a capacidade de uma única máquina. Aprender a trabalhar com essas ferramentas te prepara para cenários profissionais reais.

E por que usar o Databricks em vez de apenas utilizar as ferramentas já disponíveis em um provedor de nuvem? Esses provedores, como AWS, GCP e Azure, de fato disponibilizam ferramentas de processamento, armazenamento e visualização de dados. No entanto, para operar de forma integrada entre essas ferramentas exige um esforço, assim como incrementar uma complexidade de gestão de recursos, pois teremos diferentes serviços sendo operados e sendo mais “espalhados”. O Databricks já concentra todas as ferramentas em um único local, o que reduz o trabalho de integração e configuração de ambiente, além de facilitar a gestão.

Referências:

Curso Gratuito de Fundamentos da Databricks
Documentação oficial do Databricks (A documentação oficial será sua melhor aliada para tirar dúvidas e entender como a plataforma funciona)


Lakehouse
O Lakehouse é uma arquitetura que unifica Data Lake e Data Warehouse em um único ambiente. A ideia central: usar o storage barato e flexível do Data Lake, mas aplicar sobre ele as capacidades que antes só existiam no Data Warehouse:

Transações ACID: garantia de que operações de escrita são consistentes, mesmo com múltiplos processos gravando simultaneamente. Sem isso, uma falha no meio de uma carga pode corromper toda a tabela.
Schema enforcement e evolution: os dados passam a ter esquema definido (como em um banco relacional), mas com flexibilidade para evoluir esse esquema ao longo do tempo (adicionar colunas, mudar tipos).
Consultas SQL performáticas: otimizações como indexação, cache e compactação permitem rodar consultas analíticas diretamente sobre o Data Lake com performance comparável a um Data Warehouse tradicional.
Governança e controle de acesso: quem pode ler o quê, auditoria de acessos, catalogação de dados.
Suporte a dados estruturados e não estruturados no mesmo ambiente.
O Lakehouse não é mágica, ele é possível graças a formatos de tabela abertos que adicionam capacidades transacionais sobre arquivos em storage de objetos. No caso do Databricks, é utilizado de forma nativa o Delta Lake, formato padrão do Databricks; transações ACID, time travel, schema evolution.



Como isso se conecta ao trabalho

Quando vocês sobem dados para o Databricks e criam tabelas, vocês já estão operando dentro de um Lakehouse. O storage por trás é um Data Lake simples (arquivos em nuvem), mas as tabelas Delta adicionam a camada de confiabilidade e performance que permite consultar esses dados com SQL como se estivessem em um Data Warehouse tradicional.

Na prática, isso significa que vocês não precisam de dois ambientes separados: o mesmo local onde armazenam dados brutos é onde vão modelar tabelas finais e rodar consultas analíticas para responder às perguntas do objetivo.



Referências:

Lakehouse Architecture (Databricks Documentação Oficial)
Data Warehouse vs Data Lake vs Lakehouse
O que é Apache Spark? (Artigo da Databricks sobre essa ferramenta de processamento)
O que é Delta Lake? (Artigo da Databricks que explora o Delta Lake, uma tecnologia que permite a implementação do Lakehouse e é utilizada por padrão pela plataforma)
Objetos de banco de dados em Databricks (Artigo da Databricks que exibe os principais objetos existentes na plataforma: catálogo, esquemas...)


Arquitetura Medalhão
A Arquitetura Medalhão é o padrão de organização de dados adotado pelo Databricks e amplamente utilizado no mercado para estruturar as camadas de um Data Lakehouse. O nome vem da analogia com medalhas: Bronze, Silver e Gold, onde cada camada representa um nível crescente de refinamento e confiabilidade dos dados.



Por que organizar em camadas?

Imagine uma refinaria de petróleo. O petróleo bruto chega sujo, misturado, inutilizável como combustível. Ele passa por estágios de refino até virar gasolina, diesel ou querosene — cada um com um grau de pureza e um uso específico. Com dados é a mesma coisa: o dado bruto que chega de uma API, de um arquivo CSV ou de um banco transacional raramente está pronto para responder perguntas de negócio. A arquitetura medalhão organiza esse processo de refino em etapas claras, cada uma com responsabilidade bem definida.



Bronze: O dado como ele veio

Esta camada armazena os dados exatamente como foram recebidos da fonte original, sem nenhuma alteração. Arquivo CSV chegou com coluna faltando? Fica registrado assim. JSON veio com campos aninhados e nomes estranhos? Entra do jeito que está.

O objetivo aqui é preservar a rastreabilidade: se algo der errado nas camadas seguintes, você sempre pode voltar ao Bronze e entender o que chegou originalmente. Pense como um cofre de evidências, você não altera a evidência, apenas a guarda.

Na prática: tipicamente se adiciona metadados de controle, como a data em que o dado foi ingerido e a fonte de origem.



Silver: O dado limpo e padronizado

Aqui acontece o trabalho pesado de limpeza e padronização:

Remoção de duplicatas
Tratamento de valores nulos
Padronização de formatos (datas, moedas, encoding de texto)
Tipagem correta das colunas (o que era string vira número, data vira timestamp)
Validações de qualidade básicas
O Silver é onde os dados começam a ficar confiáveis e consultáveis. Um Cientista de Dados ou Analista já consegue explorar essa camada para entender o que tem disponível, mesmo que ainda não esteja no formato ideal para responder perguntas específicas.



Gold: O dado pronto para consumo

A camada Gold contém dados modelados e agregados para responder perguntas de negócio. Aqui entram as tabelas fato e dimensão do Esquema Estrela, métricas pré-calculadas, visões consolidadas. É o que alimenta dashboards, relatórios e modelos de machine learning.



Exemplo concreto

Na camada Bronze, você tem registros brutos de transações de e-commerce. Na Silver, essas transações estão limpas, deduplicadas e com tipos corretos. Na Gold, você tem uma tabela fato_vendas_diarias com receita total por categoria de produto por dia pronta para alimentar um dashboard de acompanhamento de vendas. Do ponto de vista de implementação, na Databricks, cada camada poderá ser representada por um catálogo, organizando semanticamente pelos schemas e tabelas respectivas. 



Como isso se conecta ao trabalho

No contexto do MVP, o fluxo do pipeline que vocês vão construir mapeia diretamente para essa arquitetura:

Coleta (dado bruto salvo na nuvem): Bronze
Transformações de limpeza e padronização (ETL):Silver
Modelagem final + análises de negócio: Gold
Não é obrigatório nomear suas tabelas como "bronze", "silver" e "gold", mas é importante que o pipeline reflita essa progressão lógica: dado bruto → dado limpo → dado pronto para responder perguntas. Isso demonstra que você compreende como pipelines de dados são estruturados em ambientes profissionais.



Referências:

Medallion Architecture (Databricks Documentação Oficial)
2. Objetivo: Comece pelo "porquê"
Por que esta etapa vem primeiro?

Imagine que você vai ao supermercado sem lista de compras: volta com coisas desnecessárias e esquece o essencial. Da mesma forma funciona quando trabalhamos com dados. Se você começa a coletar dados sem saber que perguntas responder, vai gastar tempo com informações que não servem para nada e deixar de buscar as que realmente importam.


O que fazer:

Descreva claramente o problema que deseja resolver. Exemplo: “Quero entender quais fatores mais influenciam o preço de imóveis em São Paulo."
Enumere as perguntas específicas que deseja responder. Exemplos:
                 - A metragem tem mais impacto no preço do que a localização?

                 - Imóveis próximos ao metrô são significativamente mais caros?

Essas perguntas vão guiar todas as etapas seguintes, da escolha da base de dados até a análise final.
Importante: não remova perguntas que não conseguiu responder ao longo do trabalho. Deixe o objetivo original intacto. Na autoavaliação final, discuta o que conseguiu e o que não conseguiu atingir e por quê. Isso demonstra maturidade analítica. O fato de não conseguir responder todas as perguntas não afetará a nota final do seu trabalho.


Uma pergunta que pode surgir é: “mas desenvolver essas perguntas não é trabalho do Cientista de Dados? Por que Engenharia de Dados temos que se preocupar com isso?”. É uma dúvida justa e a resposta está em como as coisas funcionam no mercado real. No dia a dia de uma empresa, quem identifica as perguntas de negócio geralmente são times de Ciência de Dados, Analistas ou áreas de Inteligência de Negócios (BI). Essas áreas detectam uma necessidade, por exemplo, "precisamos entender por que a taxa de cancelamento subiu no último trimestre" e repassam essa demanda ao time de Engenharia de Dados. A partir daí, o Engenheiro de Dados precisa entender profundamente o que se quer responder para tomar decisões técnicas corretas: quais fontes de dados buscar, quais campos são relevantes, como modelar as tabelas, qual granularidade temporal é necessária, se os dados precisam ser atualizados em tempo real ou se uma carga diária basta. Todas essas decisões dependem do destino final, se você não sabe para que os dados serão usados, não tem como decidir como coletá-los, transformá-los e organizá-los. 

É como construir uma estrada sem saber para qual cidade ela deve levar: você pode até pavimentar bem, mas não vai servir para quem precisa chegar ao destino certo. Portanto, mesmo que formular as perguntas de negócio não seja responsabilidade exclusiva do Engenheiro de Dados, saber dialogar com quem as formula e compreendê-las a fundo é uma competência essencial da função. Neste trabalho, você exercita esse ciclo completo justamente porque, na prática, um pipeline construído sem clareza do objetivo final é um pipeline que vai precisar ser refeito.

3. Plataforma: Onde o pipeline vai rodar
Databricks Free Edition
Para este trabalho, usaremos o Databricks Free Edition, que é uma versão gratuita com limitações de recursos (cluster menor, sem funcionalidades enterprise/comercial), mas suficiente para o escopo do MVP. E o melhor sem necessidade de cartão de crédito e sem trabalho de conexão de conta com outro provedor de nuvem. Nessa versão gratuita, a Databricks utiliza seu próprio ambiente AWS por baixo dos panos, permitindo que o usuário foque nas funcionalidades da Databricks e no processo de dados sem necessitar de comunicação, configuração ou custos adicionais com um provedor de nuvem terceirizado.

- Databricks Free Edition (Crie sua conta por aqui e construa seu MVP por aqui)

Importante: você não é obrigado a usar Databricks. Outras plataformas (AWS, GCP, Azure nativos) serão aceitas e avaliadas igualmente. Porém, o suporte e os materiais de apoio do curso estarão focados no Databricks. Por isso, RECOMENDAMOS FORTEMENTE que utilize Databricks para conseguir garantir um melhor suporte por parte do time responsável pelo MVP.

4. Detalhamento das Etapas do MVP
4.1 Busca pelos Dados
Por que isso importa?

Seus dados são o combustível do pipeline. Uma base de dados mal escolhida (seja incompleta, desatualizada ou desconectada do seu objetivo) compromete todo o restante do trabalho. É como tentar cozinhar uma receita italiana com ingredientes japoneses: pode até sair algo, mas não vai ser o que você planejou.



O que fazer:

- Escolha uma base de dados alinhada às perguntas definidas na etapa de objetivo.

- Verifique a licença de uso da base. Algumas permitem uso apenas acadêmico, outras são totalmente abertas. Isso precisa constar na documentação do MVP.



Repositórios de dados abertos sugeridos:

Kaggle Datasets:  Maior comunidade de ciência de dados; milhares de datasets com contexto e notebooks de exemplo. Inclusive leia as descrições dos datasets e veja os fóruns/notebooks atrelados, ajudará no desenvolvimento de mais perguntas e entendimento dos contextos/problemas do dataset em questão.
Databricks Public Datasets: A própria Databricks disponibiliza datasets públicos e gratuitos que já estão disponíveis ao criar sua conta no Databricks Free Edition.
Google Cloud Public Datasets: Datasets hospedados no BigQuery, prontos para consulta.
Portal da Transparência: Dados públicos do governo brasileiro (gastos, servidores, convênios)
IMDB Datasets: Dados de filmes, séries, avaliações e elenco
Yelp Open Dataset: Avaliações de estabelecimentos comerciais |
Tableau Public Datasets: Lista curada de datasets públicos variados
Dados Abertos Brasil: Portal oficial de dados abertos do governo federal


Por que não existe um template/escopo fixo de objetivo? Uma dúvida comum neste ponto é: "Professor, não tem um modelo pronto que eu possa seguir?" A resposta curta é: não, e isso é proposital. No mercado de trabalho, ninguém vai te entregar um problema embalado e formatado. O que chega ao time de dados é uma necessidade vaga, muitas vezes mal definida: "a gente tá perdendo clientes e não sabe por quê", "preciso de um relatório de vendas", "quero entender o comportamento dos usuários". Cabe a você transformar essa necessidade nebulosa em perguntas concretas e acionáveis.



Recomendamos leitura:

O que são dados abertos? (Open Knowledge Foundation)
Entendendo licenças de dados (Creative Commons)


4.2 Coleta:Trazendo os dados para a nuvem
Por que não basta baixar na minha máquina?

No contexto profissional, dados ficam armazenados em ambientes centralizados na nuvem (como um Data Lakehouse) para que múltiplas pessoas e sistemas possam acessá-los de forma controlada, segura e escalável. Neste trabalho, você pratica exatamente esse fluxo: colocar os dados em um local acessível pela plataforma de processamento.



O que fazer:

- Caso simples: baixe o dataset (CSV, JSON, Parquet) e faça upload para o Databricks. Também é possível importar dados a partir de um blob storage, como o AWS S3, ou do Google Drive.

- Caso avançado: se os dados não estão disponíveis em arquivo pronto, pode ser necessário construir robôs de coleta (web scraping) para extrair as informações de um site ou realizar a coleta via uma requisição de API.  Como o foco desse MVP é explorar a parte de pipeline de dados e uso do ambiente Databricks (ou outro ambiente nuvem), indicamos que siga esse caminho apenas se você tiver experiência nesse processo (ou tempo disponível para a curva de aprendizado necessária além do que ainda será explorado).

- Dados empresariais reais: se optar por dados da empresa onde trabalha, anonimize informações sensíveis (nomes, CPFs, dados financeiros individuais) antes de subir para qualquer ambiente externo.



Referências:

- Trabalhar com arquivos em volumes do Unity Catalog (Documentação Oficial da Databricks de como trabalhar com arquivos dentro do Volumes)

- Tutorial: Importar e visualizar dados do CSV de um Notebook (Tutorial oficial da Databricks de como importar arquivos via Notebook de diferentes formas)

- Como criar o Databricks Free Edition e enviar arquivos de dados | Guia passo a passo #freeEdition (Vídeo não oficial, mas explora a ferramenta "Data Ingestion" da Databricks que possibilita extrair arquivos do Google Drive, OneDrive, AWS S3)


4.3 Modelagem: Organizando os dados com propósito
Por que modelar?

Dados brutos são como peças de Lego espalhadas pelo chão. Modelar é montar essas peças numa estrutura que faça sentido para as perguntas que você quer responder. Sem modelagem, suas consultas ficam lentas, confusas e propensas a erros.



Caminhos possíveis (não os únicos):

Esquema Estrela (Star Schema): Quando há um fato central (vendas, transações, eventos) cercado de dimensões (cliente, produto, tempo). É uma estrutura clássica de Data Warehouse, otimizada para consultas analíticas.

Esquema Snowflake: Variação do estrela, com dimensões normalizadas (quebradas em sub-tabelas). Reduz redundância, mas aumenta a complexidade das consultas. 

Modelo Flat (por conceito): Cada conceito vira uma tabela ampla, sem normalização rígida, aplicada normalmente em Data Lake.

Esses modelos, assim como outros, podem ser incorporados dentro do contexto do Databricks (Lakehouse) para guiar como as tabelas serão estruturadas.



O que fazer?

Independente do modelo, você deve criar um Catálogo de Dados: um documento/sistema que descreve cada tabela e cada coluna do seu modelo. Isso existe porque, na prática, dados sem documentação viram "caixa preta", ninguém sabe o que significa cada campo, quais valores são válidos, de onde vieram. No Databricks já existe esse catálogo disponível para ser utilizado que é o Unity Catalog. 

O catálogo deve conter, para cada tabela existente e seus campos (colunas da tabela):

- Descrição do contexto e do que consiste os dados da tabela.

- Nome e descrição do que cada campo naquela tabela representa

- Tipo de dado (texto, número inteiro, decimal, data, booleano) de cada campo

- Domínio de valores de cada campo: para numéricos, os valores mínimos e máximos esperados; para categóricos, as categorias possíveis. Essa informação pode vim na descrição do campo.

- Linhagem dos dados: de qual fonte o dado veio e se houve alguma transformação ou junção para compô-lo. Essa informação pode vim na descrição do campo ou exibido de forma diagramável (Databricks auxilia nesse aspecto).



Referências:

Star Schema vs Snowflake Schema
Data Catalog: O que é e por que importa? — Alation
Databricks Unity Catalog 


4.4 Carga: Construindo o pipeline de ETL
O que é ETL?
ETL significa Extract, Transform, Load, ou seja, Extrair, Transformar e Carregar:

Extract (Extrair): ler os dados da fonte original (arquivo CSV, API, banco de dados).
Transform (Transformar): limpar, padronizar, enriquecer e reorganizar os dados conforme o modelo definido. Exemplos: converter datas para um formato único, juntar duas tabelas por uma chave comum, remover duplicatas.
Load (Carregar): gravar os dados transformados no destino final.
Por que não simplesmente copiar os arquivos? Porque dados brutos quase nunca estão prontos para análise. Campos vêm em formatos diferentes, existem duplicatas, valores faltantes, inconsistências entre fontes. O ETL é o processo que resolve tudo isso de forma reprodutível e documentada, se você precisar refazer amanhã com dados novos, o pipeline faz sozinho.



O que fazer:
Construa o pipeline de dados dentro da plataforma escolhida (no Databricks, isso é feito via Notebooks com PySpark ou SQL) para atender a modelagem desejada e tratar os problemas de qualidade. Provavelmente, essa pipeline irá representar múltiplos processos de ETL (fluxo entre tabelas).
Você pode fazer tudo em um único Notebook, bem como ramificar um notebook para cada ETL (leitura de uma tabela, transforma e carrega em outra tabela). Foque de forma que facilite sua vida na implementação e mantenha a organização.
Documente cada transformação: o que foi feito, por que foi feito e qual o impacto nos dados. Exemplo: "Realizei um JOIN entre a tabela de vendas e a tabela de produtos pelo campo `product_id` para enriquecer cada transação com o nome e categoria do produto."


4.5 Análise: Qualidade de Dados e Respondendo as perguntas
Esta é a etapa final que visa justamente realizar a análise de qualidade de dados e responder as perguntas de negócio levantadas na primeira etapa. Dividiremos em 2 partes: Qualidade de Dados e Análise Final de Dados.


Qualidade de Dados
Por que verificar a qualidade antes de analisar? Porque analisar dados sujos é como tomar decisões baseado em informações erradas. Se um campo de "idade" tem valores negativos ou uma coluna de "estado" tem abreviações inconsistentes ("SP", "sp", "São Paulo"), suas conclusões podem estar completamente distorcidas.



O que fazer:

Para cada atributo do seu conjunto de dados no processo inicial de captura, verifique:

- Completude: existem valores nulos ou vazios? Em que proporção?

- Consistência: os valores seguem um padrão esperado? (ex: datas no formato correto, CEPs com 8 dígitos)

- Unicidade: existem duplicatas onde não deveria haver?

- Acurácia: os valores fazem sentido no contexto? (ex: temperatura de 500°C no Brasil)

- Outliers: existem valores extremos que podem distorcer análises estatísticas?

No geral, explorando esses pontos em cada atributo, auxilia a explorar perguntas como: Existem problemas no conjunto de dados? Caso haja, como esses problemas podem ser resolvidos para que não afetem as respostas das perguntas que quer solucionar?

Se encontrar problemas, documente como os tratou. Se não encontrar problemas (bases curadas podem estar limpas), é esperado que na análise feita seja exibido isso e que evidencie que a verificação foi realizada.



Análise Final de Dados
O que fazer:

- Para cada pergunta definida nos objetivos, realize a análise técnica (consultas SQL, scripts Python e/ou visualizações).

- Para cada resposta obtida, discuta o resultado: o que os números significam no contexto do problema? Exemplo: "A análise mostra que 73% dos imóveis próximos ao metrô têm preço por m² acima da mediana da cidade, sugerindo forte correlação entre proximidade ao transporte público e valorização."

- Ao final, faça uma discussão geral conectando todas as respostas ao problema original.

- Você pode utilizar a própria plataforma Databricks (ou a que foi escolhida para fazer a pipeline) para apoiar essa etapa combinada com outras ferramentas:

          - SQL (consultas diretas no Databricks seja via editor SQL ou utilizando um próprio Notebook)

         - Python + Pandas (análise exploratória)

         - Matplotlib / Seaborn (visualizações)

Não é obrigatório dominar todas. Se ainda não cursou disciplinas de análise exploratória ou visualização, SQL puro (no Databricks) é suficiente para responder as perguntas.

5. Especificação da Entrega e Requisitos
1. O trabalho é individual. Em caso de trabalhos iguais resultará em nota zerada de ambos.

2. O trabalho deve ser feito dentro de uma plataforma na nuvem, reforçando a recomendação do uso da Databrikcs, mas aceitamos os cenários do uso de provedores como a AWS, GCP e Azure. Utilizar google colab não é válido e resultará em nota zerada do MVP!

3. Deverá ser disponibilizado todo código construído em um repositório público do GitHub. No Databricks, é possível conectar com um repositorio por meio do Databricks Repos.  Referência: Tutorial - Getting Started with Databricks Repos

4. Não é necessário a disponibilização dos dados utilizados.

5. No repositório, coloque um markdown (ReadME.md) ou um arquivo pdf que irá agrupar os seguintes tópicos:

Contexto de Negócios e Perguntas (Etapa 2. e 4.1): perguntas de negócio que foram formuladas, explicação do contexto dos dados brutos e resumo da estrutura desses dados brutos (colunas e tabelas). Explique sobre a licença dos dados.
Carga dos Dados (Etapa 4.2): Explicação da carga de dados, como foi feita e referência ao script no GitHub (se aplicável).
Modelagem e Catálogo de Dados (Etapa 4.3): Explicação da modelagem com a estrutura das tabelas (catálogo de dados transcrito e screenshots do sistema de catálogo). 
Pipeline de Dados (Etapa 4.4): Explique como organizou o processo de pipeline ETL, se tudo foi feito em um único notebook ou se ramificou e como ramificou. Adicione referência aos scripts disponibilizados no Github e screenshots que evidencie que essas tabelas foram salvas (persistidas) na plataforma de nuvem utilizada.
Qualidade de Dados (Etapa 4.5): Quais problemas foram detectados e como resolveu cada um deles, que transformações foram feitas.
Análise de Dados (Etapa 4.5): Análise feita e respondendo as perguntas elaboradas na etapa 4.1.
Autoavaliação: Ao finalizar o trabalho, é esperado que o aluno faça uma autoavaliação contendo uma discussão sobre se conseguiu atingir os objetivos delineados antes do início das outras etapas, suas dificuldades encontradas na execução do trabalho, bem como trabalhos futuros para enriquecer o problema e sua solução em seu portfólio.
6. Cada tópico no item 5 deverá estar explicitamente exibido no documento (utilizando uma organização de títulos/subtítulos, por exemplo) e deixar claro qual tópico se refere (pode usar o mesmo nome descrito em cada subitem do item 5). Exemplo: Um Título 1  “Contexto de Negócio e Perguntas (Etapa 2 e 4.1)”, o corpo em seguida se refere a resposta desse tópico no seu trabalho.

7. Algumas tarefas das etapas do trabalho podem ser feitas a partir de componentes visuais da plataforma de nuvem. Desta forma, deve-se gerar evidência da execução destes passos através de screenshots (agregados no documento do item 5).

8. Deve-se gerar evidência dos resultados das respostas às perguntas que definem o problema do MVP através de screenshots agregados no documento do item 5).

9. Vídeos e Áudios não serão aceitos por conta da quantidade de trabalhos a serem corrigidos e, portanto, não serão considerados na correção.

5.2 Critérios de avaliação
Objetivo (1,0 pt). O objetivo do trabalho deve ser muito bem detalhado; é um planejamento do trabalho, contendo de forma clara e objetiva o problema a ser resolvido e as perguntas de negócio a serem respondidas. Será avaliada a qualidade desta descrição.
Coleta (0,5 pt). Será avaliada a documentação sobre a coleta dos conjuntos de dados (como foi feita a coleta e o contexto desses dados).
Modelagem (2,0 pt). Será avaliada a qualidade da modelagem dos dados, nesse caso quais tabelas foram criadas, como elas ficaram organizadas e as suas respectivas colunas (1,0 pt) e documentação do Catálogo de Dados (1,0 pt).
Carga e Pipeline (1,0 pt). Será avaliada a documentação do processo de subida desses dados na plataforma de nuvem (explique como foi feito e em caso de scripts feitos adicione a referência na documentação disponibilizando pelo repositório Git da etapa 3), bem como os scripts posteriores que compõe a pipeline como um todo.
Qualidade de Dados (1,0 pt): Serão avaliados a análise de qualidade dos dados entendendo os problemas detectados e como foram considerados no processo de modelagem e pipeline.
Análise (2,0 pt). Serão avaliados a análise da solução do problema de forma correta (1,0 pt) e bem analisada pela discussão a partir das respostas obtidas (1,0 pt).
Autoavaliação (0,5 pt). Será avaliada a autoavaliação do aluno com as questões pertinentes sobre o atingimento de seus objetivos traçados no início do trabalho.
Capricho (2,0 pt). Aqui serão avaliados o capricho e a qualidade geral do trabalho como um todo de forma subjetiva.
