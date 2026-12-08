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
(mesmos campos)

## SQL
(mesmos campos)

## ML
(mesmos campos)

## NLP
(mesmos campos)

## DW
(mesmos campos)

## visualização
(mesmos campos)

## pipeline integrado
(mesmos campos)

## api
(mesmos campos)

## Nuvem (AWS)
Uma entrada para cada decisão abaixo, com os mesmos campos:
- Alternativa ao recurso bloqueado para criar o bucket
- Definição e propósito de cada camada (`raw`, `silver`, `gold`)
- Regras de validação da silver e tratamento dos rejeitados
- Escolha das tabelas gold
- Tipo e número de workers do job
- Organização física dos dados comparada no Athena
