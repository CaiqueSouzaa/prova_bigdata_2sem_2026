# Planejamento do Projeto — Plataforma de Dados da MercadoFacil

> **Documento elaborado antes da implementação**, seguindo as diretrizes do enunciado e os conceitos de planejamento de projetos de Big Data. Ao final da construção do projeto, a arquitetura e este documento serão revisados na seção [Revisão pós-implementação](#53-revisão-pós-implementação).

---

## 1. Problema de negócio

A **MercadoFacil** é um marketplace de e-commerce que registra continuamente eventos de navegação e compra dos usuários (`view`, `add_to_cart` e `purchase`), mantém um catálogo heterogêneo de produtos e coleta avaliações textuais (`reviews`) com notas de 1 a 5. À medida que o volume de interações cresce da casa de dezenas de registros de teste para milhões de eventos em produção, a empresa enfrenta cinco gargalos concretos que impedem decisões orientadas a dados:

1. **Fragmentação de formatos e fontes:** os dados operacionais chegam em múltiplos formatos (JSON Lines, arrays JSON, texto livre e Parquet colunar) e não possuem uma camada padronizada que integre catálogo, eventos e avaliações.
2. **Falta de visibilidade confiável sobre receita e funil de conversão:** o time comercial precisa consolidar receita por usuário e por categoria, identificar o ranking das categorias líderes e medir a participação percentual (`pct_share`) de cada uma sem depender de planilhas manuais.
3. **Ausência de inteligência preditiva e qualitativa:** a plataforma ainda não aproveita o histórico de eventos para estimar propensão à conversão em compra, nem analisa automaticamente o sentimento das avaliações textuais para cruzar com a nota numérica (`rating`) atribuída pelos clientes.
4. **Risco de qualidade e governança em escala:** na ingestão de milhões de eventos em nuvem, registros nulos, duplicados, com `event_type` fora do domínio ou preços inválidos podem contaminar indicadores financeiros se não forem validados e isolados antes do consumo analítico.
5. **Dificuldade de consumo pelos times de produto e BI:** mesmo quando os cálculos existem em lote, faltam uma camada analítica consultável via SQL serverless na nuvem (Athena) e um serviço HTTP local de baixa latência para expor KPIs já consolidados para aplicações consumidoras.

O projeto resolve esse cenário construindo, do zero, uma plataforma de dados ponta a ponta que valida todos os paradigmas de Big Data em ambiente local reprodutível (container Docker) e escala o pipeline de ingestão, validação e modelagem analítica para a nuvem AWS (AWS Academy Learner Lab).

---

## 2. Objetivos (mensuráveis)

Todos os objetivos abaixo foram definidos com critérios verificáveis de aceite:

| # | Objetivo | Meta mensurável / critério de verificação |
|---|---|---|
| **O1** | **Ambiente reprodutível offline** | Construir `Dockerfile` com Python 3.10, JDK 17 e as versões exatas de `requirements.txt`, executando os 11 estágios via `./run.sh` sem acesso à rede e sem credenciais AWS, com código de saída `0` em sucesso e diferente de `0` em erro. |
| **O2** | **Conformidade total nos 11 estágios locais** | Entregar os estágios `wordcount`, `stream`, `nosql`, `rdd`, `sql`, `ml`, `nlp`, `dw`, `viz`, `pipeline` e `api` atendendo 100% dos contratos de formato (CSV UTF-8 com `,` e `\n` sem índice; JSON UTF-8 com chaves ordenadas; monetários e percentuais com exatamente 2 casas decimais) e os requisitos de competência de cada tema. |
| **O3** | **Integridade do catálogo NoSQL** | Implementar *parser* e *printer* do catálogo de produtos garantindo a propriedade *round-trip* `parse(print(parse(x))) == parse(x)` comprovada por suíte automatizada (`pytest` + `hypothesis`). |
| **O4** | **Qualidade e avaliação crítica em ML e NLP** | Reproduzir exatamente o experimento de classificação (`DecisionTreeClassifier`, `random_state=42`, split 70/30 sem a coluna `event_type_idx` para eliminar *data leakage*), comparar a acurácia contra uma linha de base explícita e cruzar o sentimento léxico das reviews com o campo `rating`. |
| **O5** | **Serviço HTTP de consulta local** | Disponibilizar o estágio `api` em `0.0.0.0:8000` (porta configurável via `--port`), pronto em `/health` em até **30 segundos**, somente leitura, atendendo requisições concorrentes e retornando `404`/`405` padronizados em JSON para erros. |
| **O6** | **Infraestrutura como Código e ETL em escala na AWS** | Provisionar no AWS Academy Learner Lab (`us-east-1`, `LabRole`) via Terraform (`aws` `5.31.0`, `fmt -check`, `validate` e `plan` sem erros) um Data Lake Medallion (`raw/`, `silver/`, `quarentena/`, `gold/`) com AWS Glue 4.0 processando **5.000.000 de eventos** (além de execução local validada em disco sobre volume menor), desviando 100% dos registros inválidos para `quarentena/` com motivo explícito. |
| **O7** | **Consumo analítico e controle de custos na nuvem** | Catalogar a camada `gold/` com Glue Crawler, executar consultas no Amazon Athena comparando duas organizações físicas da mesma tabela (medindo volume escaneado e tempo), estimar o custo ponta a ponta para **1 TB por base**, registrar as **6 evidências** com timestamp e encerrar cada sessão com `terraform destroy`. |
| **O8** | **Documentação técnica completa** | Produzir toda a documentação exigida (`fundamentos.md`, `modelo-dimensional.md/.sql`, `visualizacao.md` com ≥ 2 gráficos PNG, `planejamento.md` + diagrama de arquitetura, `analise.md`, `api.md`, `DECISOES.md`, `USO_DE_IA.md`, `REGRAS_SILVER.md` e `aws-lab/nuvem.md`) com histórico de commits incremental. |

---

## 3. Dados e fontes

Os dados da MercadoFacil são gerados de forma 100% determinística pelo script de referência `gerar_dados.py` (semente fixa `seed = 42`), que produz **o mesmo schema** tanto para a amostra local quanto para o dataset em escala, garantindo coerência ponta a ponta entre desenvolvimento local e processamento na nuvem.

### 3.1 Entidades e arquivos gerados

| Arquivo | Formato | Campos / Schema | Papel no pipeline |
|---|---|---|---|
| `events.jsonl` / `events.parquet` | JSON Lines / Parquet (Snappy) | `event_id` (str), `user_id` (int), `product_id` (int), `event_type` (`view`, `add_to_cart`, `purchase`), `price` (double), `ts` (long epoch em segundos) | Fluxo de eventos (`stream`), cálculo de receita (`rdd`, `sql`) e ingestão `raw/` na AWS. |
| `products.json` / `products.parquet` | Array JSON / Parquet (Snappy) | `product_id` (int), `category` (str), `brand` (str), `price` (double), `title` (str) | Catálogo NoSQL (`nosql`), enriquecimento de categoria (`sql` e Glue ETL). |
| `reviews.jsonl` | JSON Lines | `review_id` (str), `product_id` (int), `rating` (int 1–5), `text` (str) | Tokenização e análise de sentimento (`nlp`) e cruzamento sentimento × `rating`. |
| `titles.txt` | Texto plano (1 título/linha) | Texto livre derivado de `products.title` | Contagem distribuída de termos no paradigma MapReduce (`wordcount`). |
| `features.parquet` | Parquet (Snappy) | `event_id`, `price`, `price_ratio`, `event_type_idx`, `user_bucket`, `converteu` (0/1) | Base tabular para o classificador de conversão (`ml`), excluindo `event_type_idx` do treino. |

### 3.2 Comparativo entre amostra local e dataset em escala

A amostra de referência em `data/amostra/` (que permanece imutável durante todo o projeto) foi inspecionada antes da implementação e apresenta os seguintes números reais, comparados ao volume padrão do modo `escala`:

| Métrica | Amostra local (`data/amostra/`, `seed=42`) | Dataset em escala (`aws-lab/data/escala/`, `seed=42`) |
|---|---:|---:|
| Eventos (`events`) | 60 registros (`7.790 B` JSONL / `5.798 B` Parquet) | 5.000.000 registros (~650 MB em JSONL) |
| Distribuição de `event_type` | `view`: 40 \| `add_to_cart`: 14 \| `purchase`: 6 | Pesos nominais do funil: 60% `view`, 30% `add_to_cart`, 10% `purchase` |
| Produtos (`products`) | 10 registros (`1.488 B` JSON / `4.068 B` Parquet) | 250.000 registros (`volume // 20`) |
| Categorias presentes | 3 na amostra (`eletronicos`: 4, `livros`: 3, `moda`: 3) de 5 do domínio (`+ casa`, `esporte`) | 5 categorias do domínio fechado |
| Avaliações (`reviews`) | 15 registros (`1.787 B` JSONL; ratings 1 a 4 presentes) | 1.250.000 registros (`volume // 4`) |
| Títulos (`titles.txt`) | 10 linhas (`225 B`) | 250.000 linhas |
| Usuários distintos | 39 usuários no intervalo `user_id ∈ [1000, 1049]` | 50 usuários no intervalo fixo `[1000, 1049]` |
| Janela temporal (`ts`) | `1704067200` a `1704070740` (1 hora, passo de 60 s) | Passo determinístico de 60 s a partir de `2024-01-01T00:00:00Z` |

---

## 4. Ferramentas de Big Data (e por que cada uma)

As escolhas abaixo conectam os conceitos teóricos de cada aula da disciplina aos requisitos técnicos e aos dados reais da MercadoFacil (e serão detalhadas com alternativas, limitações e evidências medidas em `docs/DECISOES.md`):

| Componente / Camada | Tecnologia planejada | Por que foi escolhida para a MercadoFacil |
|---|---|---|
| **Ambiente de execução** | Docker (`python:3.10-slim` + OpenJDK 17 + `requirements.txt`) | Garante paridade exata entre desenvolvimento e correção automática offline, isolando JVM para PySpark e bibliotecas numéricas pinadas (`pyspark==3.5.1`, `pyarrow==15.0.2`, `scikit-learn==1.4.2`). |
| **Processamento distribuído clássico (`wordcount`)** | Paradigma MapReduce explícito em Python/PySpark | Torna explícitas as etapas **Map** (emissão de pares `(token, 1)` preservando caixa), **Shuffle/Group** (agrupamento por chave) e **Reduce** (soma e ordenação determinística), refletindo o modelo de processamento da Aula 2. |
| **Processamento em fluxo (`stream`)** | Apache Spark Structured Streaming | Permite consumir `events.jsonl` como fluxo contínuo em micro-batches (arquitetura unificada do Spark), acumulando contagens por `event_type` sem exigir um broker Kafka externo no container offline. |
| **Catálogo semiestruturado (`nosql`)** | Modelo NoSQL orientado a documentos (JSON) + camada de repositório/agregação documental | Catálogos de e-commerce variam em atributos por categoria; o modelo documental preserva a estrutura JSON nativa de `products.json`, suporta consulta agregada por categoria e viabiliza o *round-trip* normalizado testado com `pytest`/`hypothesis`. |
| **Processamento distribuído de baixo nível (`rdd`)** | Apache Spark RDD (`SparkContext`) | Atende diretamente à manipulação distribuída com transformações (`filter`, `map`, `reduceByKey`, `sortByKey`) e ações explícitas sobre `events.jsonl`, demonstrando controle fino e grafo de linhagem antes da camada estruturada. |
| **Processamento estruturado (`sql`)** | Apache Spark SQL / DataFrames (Catalyst Optimizer) | O formato Parquet já traz esquema tipado; usar `DataFrame` + consulta SQL (`JOIN` por `product_id` e `GROUP BY category`) aproveita leitura colunar, *predicate pushdown* e expressividade declarativa. |
| **Machine Learning (`ml`)** | `scikit-learn` (`DecisionTreeClassifier`) sobre `features.parquet` | Exigido pelo contrato de reprodutibilidade exata na amostra (`random_state=42`, split 70/30); em escala de produção (terabytes), o paralelo arquitetural seria o **Spark MLlib** (discutido em `docs/DECISOES.md` e `docs/analise.md`). |
| **NLP (`nlp`)** | Pipeline de tokenização e análise de sentimento baseada em léxico controlado | Os textos de `reviews.jsonl` usam vocabulário controlado em português; a abordagem léxica é determinística, transparente e rápida para comparar contra o `rating`, permitindo análise crítica clara das limitações frente a modelos contextuais/Spark NLP. |
| **Data Warehouse (`dw`)** | Camada de ranking analítico + Modelo Dimensional Estrela (DDL SQL) | Separa os dados transacionais da camada analítica (fato de eventos/vendas e dimensões de produto, usuário e tempo), otimizando consultas de BI como o Top 5 categorias por receita. |
| **Visualização (`viz`)** | Dataset agregado (`pct_share`) + geração programática de gráficos PNG | Aplica agregação prévia (evitando *overplotting* em milhões de eventos) para comunicar participação de receita e relação sentimento × nota em gráficos limpos e reproduzíveis. |
| **Servimento local (`api`)** | Servidor HTTP concorrente em Python (somente leitura na memória) | Sobe em poucos segundos (bem abaixo do teto de 30 s) sem dependências externas ou rede, carrega os artefatos consolidados na inicialização e serve consultas concorrentes em JSON UTF-8 ordenado. |
| **Infraestrutura como Código (Nuvem)** | Terraform (`provider aws = 5.31.0`) | Garante recriabilidade completa e destruição segura (`terraform destroy`) no Learner Lab, respeitando as restrições da `LabRole` e evitando criação de recursos IAM bloqueados. |
| **Data Lake, ETL e SQL em Nuvem** | Amazon S3 + AWS Glue 4.0 (`glueetl` PySpark) + Glue Crawler/Catalog + Amazon Athena | Arquitetura 100% serverless e desacoplada (armazenamento S3 separado de computação Glue/Athena): escala para milhões de eventos e cenários de 1 TB sem manter clusters ociosos e cobra por uso real. |

---

## 5. Arquitetura

### 5.1 Desenho de arquitetura

![Arquitetura da plataforma de dados da MercadoFacil](img/arquitetura.png)

*Arquivo-fonte editável:* [`docs/img/arquitetura.svg`](img/arquitetura.svg).

### 5.2 Decisões de desenho

1. **Separação clara entre ambiente local (Docker) e ambiente em nuvem (AWS Learner Lab):**
   - Toda a suíte dos 11 estágios (incluindo a **API local** na camada de consumo) executa dentro de um container Docker isolado, offline e sem credenciais AWS, garantindo determinismo na correção automatizada sobre `data/amostra/`.
   - O processamento em escala (5 milhões de eventos) ocorre exclusivamente na AWS (`us-east-1`), aproveitando armazenamento distribuído no S3 e computação serverless no Glue 4.0 e no Athena.

2. **Reutilização do núcleo PySpark entre local e nuvem (`aws-lab/job/`):**
   - O script de ETL da nuvem será parametrizado por caminhos de entrada e saída (aceitando tanto caminhos locais em disco quanto URIs `s3://`), permitindo validar 100% das regras de limpeza da camada `silver`, do desvio para `quarentena/` e das agregações `gold` dentro do próprio container Docker antes de consumir tempo de sessão do Learner Lab.

3. **Arquitetura Medallion (`raw` → `silver` + `quarentena` → `gold`) no Amazon S3:**
   - **`raw/`**: zona imutável de pouso dos arquivos gerados em escala, preservando fidelidade integral para reprocessamento futuro (*schema-on-read*).
   - **`silver/` + `quarentena/`**: o AWS Glue Job 4.0 impõe tipagem explícita, remove duplicatas por `event_id` e valida nulidade, domínio de `event_type` e preços positivos; registros válidos são gravados em Parquet colunar em `silver/`, enquanto registros inválidos não são descartados silenciosamente — seguem para `quarentena/` com uma coluna explícita de motivo para auditoria.
   - **`gold/`**: consolida ao menos duas tabelas de negócio em Parquet (incluindo receita por categoria com a mesma regra do estágio `sql` e uma tabela complementar de métricas comerciais), prontas para descoberta pelo **Glue Crawler** e consulta SQL no **Amazon Athena** (onde duas organizações físicas distintas serão comparadas quanto a bytes escaneados e tempo de resposta).

4. **Camada de consumo desacoplada (API local e Athena na nuvem):**
   - No ambiente local, o estágio `api` sobe como processo HTTP independente (`0.0.0.0:8000`), carrega na inicialização os artefatos pré-calculados (`revenue_by_category.csv`, `top_categories.csv`, `dashboard_dataset.csv`, `pipeline_summary.json`) e responde apenas a operações de leitura (`GET`), garantindo baixa latência, concorrência segura e ausência de efeitos colaterais em disco.
   - Na nuvem, o consumo analítico ocorre via **Glue Data Catalog + Amazon Athena**, eliminando a necessidade de manter um banco relacional provisionado continuamente.

5. **Contorno arquitetural às restrições do AWS Academy Learner Lab:**
   - Como o Learner Lab bloqueia a criação de roles/políticas IAM, toda a infraestrutura Terraform receberá o ARN da `LabRole` por variável externa (nunca versionada).
   - Como uma SCP do Learner Lab bloqueia a criação de buckets via recurso nativo `aws_s3_bucket` no Terraform, o provisionamento e a limpeza/remoção do bucket privado no `destroy` serão feitos por uma alternativa suportada pelo Lab (como recurso orquestrado via AWS CloudFormation ou provisioner/CLI controlada), documentada e justificada em `aws-lab/nuvem.md`.

### 5.3 Revisão pós-implementação

Ao término da implementação local (Parte A) e da execução real no AWS Academy
Learner Lab (Parte B), a arquitetura planejada em `docs/img/arquitetura.png` foi
revisada. A estrutura geral em três zonas (Origem → Local Docker → Nuvem AWS) e
o fluxo de camadas permaneceram fiéis ao desenho inicial, com os seguintes
ajustes práticos registrados:

1. **Bucket S3 privado via `terraform_data` + AWS CLI (`aws-lab/infra/main.tf`):**
   confirmada a restrição da SCP do Learner Lab ao recurso nativo `aws_s3_bucket`,
   consolidamos o provisionamento com `terraform_data` + `local-exec`
   (`s3api create-bucket`, `put-public-access-block`, `put-bucket-encryption` e
   `s3 rb --force` no `destroy`), eliminando a necessidade de providers extras
   ou de uma stack CloudFormation intermediária.
2. **Duas organizações físicas na camada `gold/` para benchmark no Athena:** além
   das duas tabelas de negócio agregadas (`receita_por_categoria` e
   `funil_por_categoria_marca`), o job ETL passou a materializar a tabela
   detalhada `eventos_enriquecidos` em duas versões (`eventos_enriquecidos_flat`
   com `repartition(4)` e `eventos_enriquecidos_particionado` particionada por
   `event_type` e `category`), evitando o problema de *small files* (200 arquivos
   do *shuffle* padrão) e permitindo medir empiricamente a redução de 98,22% no
   volume escaneado pelo Athena.
3. **Encerramento limpo do script no AWS Glue 4.0:** o teste inicial sobre 5.000
   eventos mostrou que `raise SystemExit(0)` é interceptado pelo runtime do Glue
   como falha; ajustamos `etl_mercadofacil.py` para encerrar naturalmente em
   `main()`, alcançando `SUCCEEDED` (256 s) nos 5.000.000 de eventos.
4. **Detalhes consolidados na Parte A:** no estágio `dw`, adotamos um *data mart*
   SQLite em memória (`dim_categoria` + `fato_receita_categoria`) com função
   analítica `ROW_NUMBER() OVER`; no estágio `pipeline`, compartilhamos uma única
   `SparkSession` entre `stream`, `rdd` e `sql` para reduzir a latência de JVM; e
   na `api`, utilizamos `http.server.ThreadingHTTPServer` da biblioteca padrão do
   Python 3.10 para manter a imagem alinhada estritamente a `requirements.txt`.

---

## 6. Riscos

| # | Risco | Categoria | Prob. | Impacto | Plano de mitigação |
|---|---|---|:---:|:---:|---|
| **R1** | **Expiração da sessão do Learner Lab (~4 h) ou bloqueio por SCPs** (ex.: `aws_s3_bucket`, criação de IAM) | Nuvem / Operacional | Alta | Alto | Desenvolver e validar 100% do Terraform (`fmt`, `validate`) e do job PySpark localmente antes de abrir o Lab; verificar serviços ativos em *AWS Details*; testar primeiro com `--volume` reduzido e só depois 5M; executar `terraform destroy` ao final de cada sessão. |
| **R2** | **Divergência de ambiente entre máquina local (Windows) e container de correção (Linux)** (quebras de linha CRLF no `run.sh`, caminhos, versão do Python/JDK) | Técnico / Ambiente | Média | Alto | Forçar quebras de linha LF (`\n`) em `run.sh` e arquivos gerados, usar somente caminhos relativos, fixar versões no `Dockerfile` (`python:3.10-slim` + JDK 17 + `requirements.txt`) e rodar toda a bateria de validação dentro do próprio container sem rede. |
| **R3** | **Violação dos contratos de saída** (diretórios `part-*` do Spark no lugar de arquivo único, casas decimais incorretas, ordenação instável ou chaves JSON não ordenadas) | Qualidade / Contrato | Média | Alto | Centralizar utilitários de escrita validada (conversão de saída Spark para arquivo único, formatação `f"{x:.2f}"`, `sort_keys=True` em JSON, UTF-8 com `\n`) e cobrir cada estágio com testes automatizados em `tests/`. |
| **R4** | **Não atendimento ao requisito de competência** (ex.: resolver `rdd` com DataFrame ou `stream` com leitura em lote simples) | Avaliação / Técnico | Baixa | Alto | Revisar o requisito de competência antes de codificar cada estágio, isolar a implementação por módulo temático e registrar a justificativa técnica ligada aos dados em `docs/DECISOES.md`. |
| **R5** | **Vazamento de dados (*data leakage*) no estágio `ml`** caso `event_type_idx` seja incluída acidentalmente no treino | Ciência de Dados | Baixa | Médio | Travar explicitamente a lista ordenada de features `["price", "price_ratio", "user_bucket"]` no código e em teste unitário, e documentar o porquê da exclusão em `docs/analise.md`. |
| **R6** | **Versionamento acidental de segredos, credenciais AWS, `terraform.tfvars`, `tfstate` ou dataset em escala (GB)** | Segurança / Git | Baixa | Crítico | Conferir `.gitignore` e `aws-lab/.gitignore` antes de cada `git add`, nunca armazenar credenciais em arquivos versionados e revisar `git status` / `git diff --cached` antes de cada commit. |
| **R7** | **Privacidade e uso ético de dados de comportamento de usuários** (correlação de `user_id` e histórico de compras sob a LGPD) | Ética / Governança | Média | Médio | Evitar coleta de PII direta nos dados analíticos, aplicar controle de acesso de menor privilégio (documentado em `aws-lab/nuvem.md`) e tratar anonimização, minimização e vieses em `docs/fundamentos.md`. |

---

## 7. Cronograma

O desenvolvimento seguirá uma sequência incremental em seis etapas, refletida em commits pequenos e frequentes no fork do projeto:

| Etapa | Escopo e entregas principais | Critério de conclusão |
|---|---|---|
| **Etapa 1 — Planejamento e Arquitetura** | Elaboração de `docs/planejamento.md` e criação do diagrama `docs/img/arquitetura.png` (+ `arquitetura.svg`). | Documento com as 7 seções completas e diagrama validado visualmente antes da escrita de código. |
| **Etapa 2 — Ambiente Base e Interface CLI** | Criação do `Dockerfile` (Python 3.10 + JDK 17 + `requirements.txt`), estrutura modular em `src/`, `tests/` e esqueleto executável do `run.sh`. | Imagem Docker construída sem erros e `run.sh` respondendo a argumentos inválidos com código de saída diferente de `0`. |
| **Etapa 3 — Estágios Locais (Parte A)** | Implementação e testes em 3 blocos: (1) `wordcount`, `stream`, `nosql` (+ teste *round-trip*); (2) `rdd`, `sql`, `ml`, `nlp`; (3) `dw`, `viz`, `pipeline`, `api`. Atualização contínua de `docs/DECISOES.md`. | Todos os 11 estágios passando nos testes unitários e de integração dentro do container Docker offline. |
| **Etapa 4 — Nuvem AWS (Parte B)** | Código Terraform (`aws-lab/infra/`), script PySpark (`aws-lab/job/`), `aws-lab/REGRAS_SILVER.md`, scripts auxiliares e validação local em disco; em seguida, execução no Learner Lab (`us-east-1`), coleta das 6 evidências, benchmark Athena, `aws-lab/nuvem.md` e `terraform destroy`. | `terraform fmt -check`/`validate`/`plan` verdes, job validado localmente e na AWS (`SUCCEEDED`), 6 evidências com timestamp e `nuvem.md` completo. |
| **Etapa 5 — Documentação Final (Parte C)** | Redação de `docs/fundamentos.md`, `docs/modelo-dimensional.md` + `.sql`, `docs/visualizacao.md` (+ ≥ 2 gráficos PNG), `docs/analise.md`, `docs/api.md`, `docs/USO_DE_IA.md` e revisão final de `docs/planejamento.md` e `docs/DECISOES.md`. | Todos os documentos revisados, cruzados com números reais da amostra e da escala, sem pendências. |
| **Etapa 6 — Validação Final e Entrega** | Bateria completa de validação offline no container, conferência de que `data/amostra/` e `gerar_dados.py` não foram alterados, conferência de ausência de segredos no Git e abertura da PR com `entrega/<SEU_RA>.md`. | 100% dos testes passando no container e PR única contendo apenas `entrega/<SEU_RA>.md` publicada no prazo. |

