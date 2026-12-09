# Decisões técnicas

> Template. Apague as instruções em itálico e preencha tudo com as **suas**
> escolhas. Cada estágio e cada parte da nuvem precisa de uma entrada.
> Argumentos genéricos ("é a mais usada", "é mais fácil") não pontuam.
> Use fatos dos dados da MercadoFacil: tamanho, formato, cardinalidade,
> distribuição, custo, tempo medido.

## Como preencher uma entrada

| Campo | O que escrever |
|---|---|
| **Problema** | O que o estágio precisa resolver, em uma frase, com o contexto dos dados. |
| **Escolha** | O que você usou (ferramenta, API, técnica ou modelo) e como ficou o desenho. |
| **Alternativas consideradas** | Ao menos uma outra opção real, e o que ela faria diferente. |
| **Por que a escolha** | Argumentos ligados ao problema e aos dados, com números ou testes seus quando possível. |
| **Limitações e riscos** | Onde a sua escolha falha, fica cara ou não escala. |
| **O que mudaria em outro cenário** | Que mudança nos dados ou nos requisitos faria você trocar de escolha. |

### Exemplo de forma (domínio fictício, não faz parte da prova)

> **Problema:** deduplicar 2 milhões de cadastros de clientes de uma rede de
> farmácias que chegam em CSV diário.
> **Escolha:** chave composta de CPF normalizado e data de nascimento, mantendo o registro mais recente.
> **Alternativas consideradas:** comparação aproximada de nomes.
> **Por que a escolha:** 98% dos registros têm CPF válido (medido em 50 mil
> linhas), a chave exata é determinística e roda em uma passada. A comparação aproximada custaria
> comparações quadráticas sem ganho para esses 98%.
> **Limitações e riscos:** os 2% sem CPF não são deduplicados; CPF digitado errado gera duplicata.
> **O que mudaria:** se a proporção sem CPF passasse de 10%, eu avaliaria combinar com comparação aproximada.

---

## Ambiente de execução (Dockerfile e `run.sh`)

- **Problema:** construir uma imagem Docker 100% reproduzível contendo Python 3.10, JDK 17 e as versões fixadas em `requirements.txt` (`pyspark==3.5.1`, `pyarrow==15.0.2`, `pandas==2.2.2`, `numpy==1.26.4`, `scikit-learn==1.4.2`, `pytest==8.2.2`, `hypothesis==6.168.0`), capaz de executar `./run.sh` a partir de qualquer diretório em ambiente offline e sem credenciais AWS.
- **Escolha:** imagem base `python:3.10-slim-bookworm` (Debian 12 fixado), com instalação via `apt-get` apenas de `openjdk-17-jdk-headless` e `procps`, symlink arquitetural `/usr/lib/jvm/java-17` (compatível com `amd64` e `arm64`), `SPARK_LOCAL_IP=127.0.0.1`, instalação das dependências Python em camada dedicada com `--no-cache-dir` e normalização de fim de linha LF + permissão executável em `run.sh` (que usa `SCRIPT_DIR` e `exec python3 -m src.cli "$@"`).
- **Alternativas consideradas:** (1) imagem `python:3.10-slim` sem fixar a distribuição Debian (tag flutuante que pode migrar para Debian Trixie, onde `openjdk-17` sai dos repositórios padrão); (2) imagem `eclipse-temurin:17-jdk` instalando Python 3.10 manualmente ou via `deadsnakes`; (3) imagem `python:3.10-alpine` (musl libc), onde rodas pré-compiladas `manylinux` de `pyarrow`, `numpy`, `pandas` e `scikit-learn` frequentemente falham ou exigem compilação C/C++ pesada.
- **Por que a escolha:** `python:3.10-slim-bookworm` combina glibc (compatibilidade imediata com *wheels* `manylinux` de `pyarrow==15.0.2` e `scikit-learn==1.4.2`, evitando compilação lenta), presença garantida de `openjdk-17-jdk-headless` nos repositórios estáveis do Debian Bookworm e tamanho reduzido em relação à imagem Debian completa. O pacote `procps` evita falhas internas dos scripts do Spark que invocam `ps`; `SPARK_LOCAL_IP=127.0.0.1` impede erros de resolução de hostname em containers sem rede; e `exec` no `run.sh` repassa sinais (`SIGTERM`/`SIGINT`) diretamente ao processo Python, essencial para o encerramento limpo do estágio `api`.
- **Limitações e riscos:** `openjdk-17-jdk-headless` soma ~250 MB à imagem final em comparação a um JRE mínimo, mas foi escolhido por atender literalmente ao requisito de JDK 17 (incluindo `javac`). A imagem não embute serviços externos (como Kafka ou MongoDB), o que condiciona os estágios `stream` e `nosql` a soluções embutidas e offline no container.
- **O que mudaria em outro cenário:** em produção multi-serviço com cluster dedicado, separaria a imagem de processamento Spark/JVM (baseada na imagem oficial do Apache Spark) da imagem leve da API HTTP (apenas Python slim, sem JDK), reduzindo tempo de deploy e superfície de ataque.

---

## wordcount
- **Problema:** contabilizar a frequência exata de palavras (preservando maiúsculas/minúsculas) nos títulos de produtos da MercadoFacil (`titles.txt`: 10 títulos e 30 tokens na amostra; 250.000 títulos e 750.000 tokens no dataset em escala), ordenando por contagem decrescente e desempate alfabético.
- **Escolha:** pipeline MapReduce explícito em Python (`src/stages/wordcount.py`) estruturado em cinco etapas nomeadas e paralelizáveis: *Input Splits* (`dividir_em_particoes`, 4 partições), *Map* (`fase_map`), *Combiner* (`fase_combiner` para pré-agregação por partição), *Shuffle & Sort* (`fase_shuffle_e_sort`) e *Reduce* (`fase_reduce`), usando `ThreadPoolExecutor` para execução concorrente das partições.
- **Alternativas consideradas:** (1) `collections.Counter` direto em laço único sobre o arquivo; (2) Hadoop Streaming / Spark RDD (`flatMap` + `reduceByKey`).
- **Por que a escolha:** o `Counter` direto violaria o requisito de competência de tornar explícitas as fases do paradigma MapReduce; já subir uma JVM Spark apenas para 10 linhas (225 bytes) adicionaria vários segundos de inicialização e mistura de competências com o estágio `rdd`. Separar `dividir_em_particoes → fase_map → fase_combiner → fase_shuffle_e_sort → fase_reduce` demonstra fielmente o modelo distribuído da Aula 2 — inclusive o papel do *Combiner* em reduzir drasticamente o volume embaralhado no *Shuffle* (na amostra, o vocabulário tem apenas 14 tokens distintos para 30 ocorrências; em escala, apenas 18 tokens distintos do vocabulário controlado para 750.000 ocorrências, uma redução de > 99,9% no tráfego de *shuffle*).
- **Limitações e riscos:** o uso de *threads* em Python está sujeito ao GIL em cargas intensivas de CPU em máquina única e mantém o dicionário de *shuffle* em memória RAM, não oferecendo distribuição em múltiplos nós nem tolerância a falhas via disco como o Hadoop MapReduce/HDFS real.
- **O que mudaria em outro cenário:** se `titles.txt` atingisse dezenas ou centenas de gigabytes com vocabulário aberto (alta cardinalidade de tokens) excedendo a RAM de um único nó, migraria a mesma lógica Map/Combiner/Reduce para um cluster Hadoop MapReduce (HDFS) ou Spark em múltiplos executores.

## stream
- **Problema:** consumir os eventos de navegação e compra (`events.jsonl`: 60 registros na amostra, 5.000.000 em escala) como fluxo contínuo, acumulando a contagem total por `event_type` (`add_to_cart`, `purchase`, `view`).
- **Escolha:** **Apache Spark Structured Streaming** (`spark.readStream.schema(SCHEMA_EVENTOS).option("maxFilesPerTrigger", 1).json(...)`), particionando a entrada JSONL em micro-lotes sequenciais (`LINHAS_POR_MICROBATCH = 20`) e executando uma consulta *stateful* com `outputMode("complete")`, `checkpointLocation` temporário e `trigger(availableNow=True)` até exaurir o fluxo.
- **Alternativas consideradas:** (1) Apache Kafka + Spark Streaming conectado a um broker externo; (2) leitura em lote (`spark.read.json`) ou gerador Python linha a linha sem motor de streaming.
- **Por que a escolha:** a leitura em lote violaria o requisito de consumo em fluxo, enquanto um broker Kafka completo não pode depender de rede ou serviços externos no container de correção. O Spark Structured Streaming já integra o ambiente pinado (`pyspark==3.5.1`), processa os arquivos em micro-batches sequenciais reais (`maxFilesPerTrigger=1` gera 3 micro-batches ordenados sobre os 60 eventos da amostra), mantém estado acumulado no *state store* com checkpoint e encerra de forma determinística via `trigger(availableNow=True)` sem `sleep` arbitrário.
- **Limitações e riscos:** há sobrecarga fixa de inicialização da JVM (~3–5 s) e criação de arquivos de checkpoint em disco, o que é desproporcional para arquivos minúsculos de 7,7 KB; além disso, o *sink* em memória (`format("memory")`) pressupõe baixa cardinalidade das chaves agregadas (aqui apenas 3 valores de `event_type`).
- **O que mudaria em outro cenário:** em produção com eventos chegando continuamente 24/7 da vitrine da MercadoFacil, substituiria a origem de arquivos locais por um tópico particionado no **Apache Kafka** (consumido com `spark.readStream.format("kafka")`), checkpoint persistente em S3 e *sink* contínuo (Delta/Iceberg ou banco de baixa latência) usando janelas temporais e *watermarking*.

## NoSQL
- **Problema:** modelar e consultar o catálogo de produtos da MercadoFacil (`products.json`: 10 produtos na amostra, 250.000 em escala) para contabilizar produtos por categoria, garantindo normalização e propriedade *round-trip* `parse(print(parse(x))) == parse(x)`.
- **Escolha:** **modelo NoSQL orientado a documentos** (`ColecaoDocumentosNoSQL` em `src/stages/nosql.py`), com *parser*/*printer* determinísticos que normalizam `product_id` (`int`), `price` (`float`) e a ordem fixa `product_id, category, brand, price, title` (preservando campos extras de esquema flexível após os cinco canônicos), índice secundário invertido por `category` e contagem via pipeline de agregação documental (`$group` + `$sort`), validado com testes de propriedade via `hypothesis`.
- **Alternativas consideradas:** (1) modelo Chave-Valor (estilo Redis, indexado apenas por `product_id`); (2) modelo Orientado a Grafos (estilo Neo4j); (3) instância externa de MongoDB rodando como serviço separado.
- **Por que a escolha:** conforme os conceitos de NoSQL da Aula 4, catálogos de e-commerce são o caso clássico do modelo **orientado a documentos**: cada produto já nasce como documento JSON autossuficiente e, em um marketplace real com categorias distintas (`eletronicos`, `livros`, `moda`, `casa`, `esporte`), os atributos específicos variam por categoria (ex.: voltagem, ISBN, numeração). Um modelo Chave-Valor obrigaria a varrer todos os valores desserializados para agregar por `category` (ou manter índices manuais duplicados), e Grafos não agregam valor quando não há travessias multi-hop entre entidades. Implementar a coleção documental com índice e pipeline de agregação em Python puro atende o container offline sem exigir um daemon `mongod` adicional.
- **Limitações e riscos:** a coleção em memória não oferece persistência durável em disco, controle de concorrência distribuída (ACID multi-documento) nem particionamento horizontal (*sharding*) entre nós.
- **O que mudaria em outro cenário:** com milhões de SKUs, atualizações concorrentes de vendedores e necessidade de persistência e replicação, migraria o mesmo modelo de documentos e pipeline (`$group`/`$sort`) diretamente para um cluster **MongoDB** (ou Amazon DocumentDB) com índice composto em `(category, brand)` e *sharding* por `product_id`.

## RDD
- **Problema:** somar o valor monetário (`price`) de todos os eventos do tipo `purchase` por `user_id` em `events.jsonl` (60 eventos com 6 compras de 6 usuários na amostra; 5.000.000 eventos com ~500.000 compras em escala), exibindo apenas compradores e ordenando numericamente por `user_id`.
- **Escolha:** API **Spark RDD** de baixo nível (`SparkContext.textFile` + cadeia explícita de transformações `filter` → `map(json.loads)` → `filter(purchase)` → `map((user_id, price))` → `reduceByKey` → `sortByKey` → ação `collect()`), sem uso de DataFrames ou Spark SQL.
- **Alternativas consideradas:** (1) `groupByKey().mapValues(sum)` em vez de `reduceByKey`; (2) DataFrame / Spark SQL (`spark.read.json`).
- **Por que a escolha:** DataFrames violariam o requisito de competência da Aula 5 (API distribuída básica com grafo de linhagem explícito). Entre os operadores de RDD, `reduceByKey` foi escolhido sobre `groupByKey` porque realiza combinação parcial em cada partição **antes** do *shuffle* (como um *Combiner*), reduzindo drasticamente o tráfego de rede quando 50 usuários (`USER_SPAN = 50`) acumulam ~500.000 eventos de compra em escala (~10.000 registros por usuário condensados a 1 parcial por partição). Além disso, usar `int(user_id)` como chave em `sortByKey(ascending=True)` garante ordenação numérica (e não lexicográfica, onde `"100"` viria antes de `"20"`).
- **Limitações e riscos:** RDDs em Python não se beneficiam do *Catalyst Optimizer* nem do motor *Tungsten*, exigindo serialização entre JVM e processos Python (*workers*), o que torna a execução mais lenta e consome mais memória que DataFrames para dados tabulares com esquema fixo.
- **O que mudaria em outro cenário:** fora do objetivo didático de demonstrar a API RDD, em produção para arquivos JSON/Parquet estruturados migraria a agregação de receita para Spark SQL / DataFrames com leitura colunar em Parquet.

## SQL
- **Problema:** calcular a receita total por categoria (`category,revenue`) juntando os eventos de compra (`events.parquet`) com o catálogo de produtos (`products.parquet`) por `product_id`, ordenando por `category` crescente.
- **Escolha:** API estruturada do **Spark SQL / DataFrames** (`spark.read.parquet` + `createOrReplaceTempView` + consulta SQL explícita com `INNER JOIN`, `WHERE e.event_type = 'purchase'`, `GROUP BY p.category` e `ORDER BY p.category ASC`).
- **Alternativas consideradas:** (1) API funcional de DataFrames (`df_events.filter(...).join(...).groupBy(...).agg(...)`); (2) DuckDB ou Pandas `merge` em memória local.
- **Por que a escolha:** o enunciado exige a API estruturada do Spark com a agregação expressa em SQL. Ao ler arquivos Parquet colunares, o *Catalyst Optimizer* aplica *column pruning* (lê apenas `event_type`, `product_id`, `price` de `events.parquet` e `product_id`, `category` de `products.parquet`, ignorando `event_id`, `user_id`, `ts`, `brand`, `title`) e *predicate pushdown* (`event_type = 'purchase'`, descartando ~90% dos eventos antes do *join*). Na amostra, a consulta junta 6 compras com 10 produtos produzindo 3 categorias (`eletronicos`: 679,58; `livros`: 885,52; `moda`: 251,16); em escala, a mesma consulta SQL roda sem alteração sobre 5 milhões de eventos e 250 mil produtos.
- **Limitações e riscos:** para a amostra minúscula (~10 KB somando os dois Parquets), o custo fixo de subida da JVM (~3 s) domina o tempo total; além disso, em escala, um *join* entre 5M de eventos e 250k de produtos pode disparar *shuffle join* se a dimensão `products` exceder o limiar padrão de *broadcast* (`10 MB`).
- **O que mudaria em outro cenário:** em produção com `products` até dezenas de MB, aplicaria hint `/*+ BROADCAST(p) */` para garantir *broadcast hash join* sem *shuffle* da tabela fato `events`; para consultas interativas ad-hoc de BI, exporia a tabela diretamente no Amazon Athena.

## ML
- **Problema:** prever se um evento da MercadoFacil resultará em conversão (`converteu = 1`, equivalente a `purchase`) a partir de `features.parquet` (60 linhas na amostra com taxa positiva de 10%; 5.000.000 linhas em escala), mantendo reprodutibilidade exata da métrica de acurácia.
- **Escolha:** leitura colunar de `features.parquet` via `pandas`/`pyarrow` selecionando estritamente `["price", "price_ratio", "user_bucket"]` (excluindo `event_type_idx`), divisão `train_test_split(test_size=0.3, random_state=42, shuffle=True)` e `DecisionTreeClassifier(random_state=42)` do `scikit-learn==1.4.2`, reportando acurácia arredondada em 4 casas decimais.
- **Alternativas consideradas:** (1) `Spark MLlib` (`DecisionTreeClassifier` distribuído); (2) incluir `event_type_idx` ou usar modelos com regularização/balanceamento (ex.: `RandomForestClassifier`, `LogisticRegression` com `class_weight="balanced"`).
- **Por que a escolha:** o contrato do estágio fixa a combinação exata de `scikit-learn`, divisão e sementes para garantir determinismo na correção automática. A exclusão de `event_type_idx` é obrigatória do ponto de vista científico porque `converteu == 1` se e somente se `event_type_idx == 2` (`purchase`), o que causaria vazamento perfeito de dados (*data leakage*, acurácia artificial de 100%).
- **Limitações e riscos:** uma árvore de decisão sem poda (`max_depth=None`) em apenas 42 exemplos de treino (70% de 60) e forte desbalanceamento de classes (~90% negativos vs. ~10% positivos) tende a sobreajustar (*overfitting*) ruído de `price` e `user_bucket`, podendo apresentar acurácia inferior ou próxima à linha de base majoritária (~90%). Além disso, `scikit-learn` opera em memória de máquina única e não escala diretamente para dezenas de GB.
- **O que mudaria em outro cenário:** em escala de milhões/bilhões de eventos, migraria o pipeline de treino para **Spark MLlib** (ou LightGBM distribuído), adicionaria engenharia de features comportamentais anteriores ao evento (ex.: histórico de `view`/`add_to_cart` na sessão) e avaliaria com métricas adequadas a classes desbalanceadas (PR-AUC, F1 e *recall* da classe `purchase`) usando divisão temporal em vez de aleatória.

## NLP
- **Problema:** calcular a contagem de tokens e classificar o sentimento (`pos`, `neg`, `neu`) de cada avaliação em `reviews.jsonl` (15 reviews na amostra; 1.250.000 em escala), ordenando por `review_id` crescente.
- **Escolha:** tokenização por espaço em branco (`str.split()`) seguida de classificação baseada em léxico controlado (`frozenset` de 14 termos positivos e 9 termos negativos em `src/stages/nlp.py`), com normalização `token.lower()` na consulta ao léxico em tempo $O(1)$ por token.
- **Alternativas consideradas:** (1) pipeline **Spark NLP** ou modelo pré-treinado Transformer (ex.: BERTimbau); (2) TF-IDF + classificador supervisionado (Regressão Logística/SVM) treinado usando `rating` como proxy de rótulo.
- **Por que a escolha:** o contrato exige exatamente a contagem de tokens por espaço em branco e o léxico fixo de palavras positivas e negativas. O uso de `frozenset` garante busca em tempo constante por token, determinismo absoluto sem download de modelos externos (ambiente offline) e execução em milissegundos na amostra (10 `neg`, 3 `neu`, 2 `pos`).
- **Limitações e riscos:** a abordagem *bag-of-words* léxica não entende escopo de negação, ironia, flexões morfológicas nem acentuação variada: por exemplo, `"nao recomendo"` contabiliza 1 termo negativo (`nao`) e 1 positivo (`recomendo`), empatando em `neu` se não houver outras palavras negativas na frase (na amostra, `"pessimo quebrou rapido nao recomendo"` só é classificado como `neg` por causa de `pessimo` e `quebrou`).
- **O que mudaria em outro cenário:** em produção com avaliações livres de clientes reais (gírias, erros ortográficos, negações e sarcasmo) em escala de milhões de registros, adotaria pré-processamento com tratamento de negação/lematização e um modelo contextual (ou Spark NLP / Transformer *fine-tuned* em português) com avaliação contínua contra as notas reais (`rating`).

## DW
- **Problema:** construir o ranking das até 5 categorias de maior receita da MercadoFacil (`top_categories.csv`) a partir de `revenue_by_category.csv` (3 categorias na amostra, 5 no domínio em escala), atribuindo `rank` a partir de 1 com desempate alfabético por `category`.
- **Escolha:** carga em um *data mart* dimensional relacional em memória com **SQLite (`sqlite3`)** (`dim_categoria` com chave substituta `sk_categoria` + `fato_receita_categoria`) e cálculo do ranking via função analítica SQL `ROW_NUMBER() OVER (ORDER BY f.revenue DESC, d.category ASC) LIMIT 5`.
- **Alternativas consideradas:** (1) ordenação direta de lista em Python (`sorted` + `enumerate`); (2) Apache Hive ou PostgreSQL rodando como serviço externo.
- **Por que a escolha:** o estágio materializa o padrão *schema-on-write* e consultas OLAP de Data Warehouse vistos na Aula 9 sem exigir um SGBD externo no container offline. O uso de `ROW_NUMBER() OVER` em SQL garante determinismo no desempate (`revenue DESC, category ASC`), separa dimensão e fato de forma coerente com `docs/modelo-dimensional.sql` e executa em poucos milissegundos sobre a tabela já agregada pelo estágio `sql`.
- **Limitações e riscos:** SQLite em memória não suporta escrita concorrente massiva, armazenamento colunar distribuído nem tabelas fato de terabytes sem pré-agregação.
- **O que mudaria em outro cenário:** em produção com histórico multi-ano e múltiplas dimensões (tempo, produto, marca, vendedor, cliente), publicaria o esquema Estrela em um Data Warehouse colunar gerenciado (ex.: Amazon Redshift) ou em tabelas Parquet/Iceberg no Data Lake consultadas via Amazon Athena / Apache Hive.

## visualização
- **Problema:** preparar o dataset analítico de dashboard (`dashboard_dataset.csv`) com participação percentual (`pct_share`) sobre a receita das categorias ranqueadas pelo estágio `dw`, garantindo 2 casas decimais e ordenação por `rank` crescente.
- **Escolha:** camada leve de pós-agregação em Python (`src/stages/viz.py`) que lê `top_categories.csv` (no máximo 5 linhas), calcula `pct_share = revenue / soma_revenue * 100` (tratando soma zero sem erro de divisão) e gera CSV limpo pronto para consumo por dashboards e pela API; os gráficos estáticos em `docs/img/` serão gerados a partir desses dados pré-agregados.
- **Alternativas consideradas:** (1) calcular percentuais diretamente sobre os 5 milhões de eventos brutos em cada abertura de dashboard; (2) acoplar um servidor BI (Apache Superset / Zeppelin) dentro do container de prova.
- **Por que a escolha:** conforme a Aula 10, visualizar grandes volumes exige **agregação prévia** para evitar *overplotting* e latência elevada. Na amostra, o dataset condensa 60 eventos em 3 linhas (`livros`: 48,76%, `eletronicos`: 37,42%, `moda`: 13,83%), e na escala condensa 5 milhões de eventos em no máximo 5 linhas — tamanho trivial que dispensa JVM/Spark e elimina overhead desnecessário na camada de apresentação.
- **Limitações e riscos:** percentuais arredondados individualmente para 2 casas decimais podem somar 100,01% ou 99,99% (na amostra: `48,76 + 37,42 + 13,83 = 100,01%`), efeito normal de arredondamento padrão; além disso, `pct_share` é relativo às categorias presentes em `top_categories.csv` (Top 5) e não ao catálogo inteiro quando houver mais de 5 categorias.
- **O que mudaria em outro cenário:** se o marketplace expandisse para dezenas de categorias e precisasse de filtros interativos (*drill-down* por marca, período e região), conectaria Apache Superset ou Amazon QuickSight diretamente às tabelas `gold/` via Athena, mantendo uma categoria agregada "Outras" para preservar o denominador de 100%.

## pipeline integrado
- **Problema:** orquestrar ponta a ponta todos os estágios anteriores a partir do diretório bruto (`data/amostra/`) e consolidar os sete indicadores-chave em `pipeline_summary.json` com garantia de consistência entre estágios.
- **Escolha:** orquestrador programático em `src/stages/pipeline.py` que invoca diretamente as funções públicas `executar(...)` de cada estágio em um diretório temporário isolado (`tempfile.TemporaryDirectory`), **compartilhando uma única `SparkSession`** entre os estágios Spark (`stream`, `rdd` e `sql`) e encerrando-a em bloco `finally`.
- **Alternativas consideradas:** (1) invocar cada estágio como subprocesso separado via `./run.sh`; (2) reimplementar os cálculos diretamente dentro de `pipeline.py` sem chamar os módulos dos estágios; (3) Apache Airflow.
- **Por que a escolha:** chamar as funções `executar(...)` dos módulos reais garante fonte única de verdade (evita divergência entre a saída isolada de um estágio e o resumo consolidado), enquanto compartilhar uma única `SparkSession` elimina duas inicializações redundantes da JVM (reduzindo o tempo de execução de ~35 s para ~12 s no container offline). Um orquestrador externo como Airflow não se justifica para um único comando CLI autocontido.
- **Limitações e riscos:** não possui controle de retentativas automáticas por tarefa, persistência de estado intermediário em caso de falha parcial nem agendamento periódico (cron/DAG distribuído).
- **O que mudaria em outro cenário:** em produção com execução diária/horária e múltiplas equipes, migraria a orquestração para **Apache Airflow** ou **AWS Step Functions**, persistindo os artefatos intermediários em camadas do S3 com monitoramento, alertas e *backfill* por partição de data.

## api
- **Problema:** expor os resultados pré-calculados da MercadoFacil (`revenue_by_category.csv`, `top_categories.csv`, `dashboard_dataset.csv` e `pipeline_summary.json`) via serviço HTTP local concorrente, somente leitura, escutando em `0.0.0.0:<porta>`, pronto em `/health` em até 30 segundos dentro do container offline.
- **Escolha:** servidor HTTP/1.1 real baseado em **`http.server.ThreadingHTTPServer`** da biblioteca padrão do Python 3.10 (`src/stages/api.py`), carregando todos os 4 artefatos em um repositório imutável em memória (`RepositorioSomenteLeitura`) na inicialização, tratando `SIGTERM`/`SIGINT` para encerramento gracioso e serializando respostas em JSON UTF-8 com `sort_keys=True` (incluindo `404` e `405` padronizados em `{"erro": "..."}`).
- **Alternativas consideradas:** (1) FastAPI + Uvicorn; (2) Flask + Gunicorn; (3) `HTTPServer` single-thread.
- **Por que a escolha:** `requirements.txt` não inclui FastAPI, Flask nem Uvicorn; adicionar frameworks externos aumentaria o risco de conflito de versões e o tamanho da imagem Docker, enquanto `ThreadingHTTPServer` já faz parte do Python 3.10, atende requisições concorrentes em *threads* dedicadas (validado com 20 requisições simultâneas nos testes), sobe em **< 0,2 segundo** (150× abaixo do teto de 30 s) e oferece controle absoluto sobre ordenação de chaves JSON, *status codes* `404`/`405` e ausência de escrita em disco. Um servidor *single-thread* foi descartado por bloquear clientes concorrentes.
- **Limitações e riscos:** o modelo *thread-per-request* do `ThreadingHTTPServer` não substitui um servidor ASGI/WSGI de produção em altíssima concorrência (milhares de conexões simultâneas), não implementa autenticação, rate-limiting, TLS nativo nem recarregamento dinâmico (*hot reload*) se os CSVs mudarem após a inicialização.
- **O que mudaria em outro cenário:** em produção voltada a clientes externos com SLA rígido e atualização frequente de dados, migraria para **FastAPI + Uvicorn/Gunicorn** atrás de um proxy reverso/API Gateway com TLS, cache HTTP/Redis, validação OpenAPI automática e leitura direta de um banco analítico ou camada `gold/` atualizada periodicamente.

## Nuvem (AWS)
Uma entrada para cada decisão abaixo, com os mesmos campos:
- Alternativa ao recurso bloqueado para criar o bucket
- Definição e propósito de cada camada (`raw`, `silver`, `gold`)
- Regras de validação da silver e tratamento dos rejeitados
- Escolha das tabelas gold
- Tipo e número de workers do job
- Organização física dos dados comparada no Athena
