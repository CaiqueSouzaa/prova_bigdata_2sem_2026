# Planejamento do projeto - MercadoFacil

Documento feito antes da implemetação do projeto de Big Data da MercadoFacil.

##1. Problema de negocio

A MercadoFacil é um marketplace de e-comerce que registra eventos dos usuarios (`view`, `add_to_cart` e `purchase`), tem um catalogo de produtos e recebe avaliações de texto (reviews com nota de 1 a 5).
Com o crescimento dos dados, de uma amostra pequena até milhoes de eventos, aparecem alguns problemas principais:
- Os dados chegam em formatos diferentes (JSONL, JSON, txt e Parquet) e nao existe uma camada unificada pra juntar tudo.
- Falta uma forma confiavel de calcular receita por usuario e por categoria, alem do ranking das categorias que mais vendem.
* Ainda nao tem modelo preditivo pra estimar conversão nem analise de sentimento das reviews cruzando com o rating.
- Em escala na nuvem, registros nulos, duplicados ou com preço/tipo invalido podem bagunçar os indicadores se nao forem separados antes.

A ideia do projeto é montar uma plataforma de dados ponta a ponta rodando primeiro local no Docker (offline) e depois escalando o ETL e as consultas analiticas pra AWS (Learner Lab).


## 2. Objetivos
Os principais objetivos definidos pro projeto são:
1) Montar um ambiente Docker com Python 3.10, JDK 17 e as bibliotecas do `requirements.txt`, rodando os 11 estagios via `./run.sh` sem internet e sem credenciais AWS.
2) Implementar os estagios locais: `wordcount`, `stream`, `nosql`, `rdd`, `sql`, `ml`, `nlp`, `dw`, `viz`, `pipeline` e `api`, seguindo os formatos de saida pedidos (CSV UTF-8 e JSON ordenado com 2 casas decimais nos valores).
3) Garantir o parser e printer no estagio `nosql` com teste de round-trip.
4) Rodar o modelo de ML (`DecisionTreeClassifier`, `random_state=42`, split 70/30) tirando a coluna `event_type_idx` pra evitar data leakage, e fazer a analise de sentimento nas reviews comparando com a nota.
5) Subir a API local de leitura na porta 8000 (`0.0.0.0:8000`) com rota `/health` e respostas em JSON.
6) Subir a infra na AWS (`us-east-1`, usando a `LabRole`) com Terraform (`aws` 5.31.0) criando a estrutura Medallion no S3 (`raw/`, `silver/`, `quarentena/`, `gold/`) e rodando o ETL no AWS Glue 4.0 com 5 milhoes de eventos, alem de catalogar com Crawler e consultar no Athena.


### 3. Dados e Fontes

Todos os dados são gerados pelo script `gerar_dados.py` com `seed = 42`, mantendo o mesmo schema tanto na amostra quanto na escala.

Arquivos principais:
- events.jsonl / events.parquet: `event_id`, `user_id`, `product_id`, `event_type` (view, add_to_cart, purchase), `price`, `ts`. Usado no stream, rdd, sql e no raw da nuvem.
- products.json / products.parquet: `product_id`, `category`, `brand`, `price`, `title`. Usado no nosql e pra enriquecer categoria no sql e no Glue.
- `reviews.jsonl`: `review_id`, `product_id`, `rating`, `text` (estagio nlp).
- `titles.txt`: titulos dos produtos pra contagem no wordcount.
- `features.parquet`: base do modelo de ML (`event_id`, `price`, `price_ratio`, `event_type_idx`, `user_bucket`, `converteu`), onde `event_type_idx` fica de fora do treino.

Sobre o volume, na amostra local (`data/amostra/`) temos 60 eventos, 10 produtos, 15 reviews e 10 titulos. No modo em escala pra nuvem são gerados 5.000.000 de eventos (uns 650 MB em JSONL), 250.000 produtos e 1.250.000 reviews.

## 4. Ferramentas escolhidas

| Camada | Ferramenta | Motivo |
|---|---|---|
| Ambiente | Docker (python:3.10-slim + OpenJDK 17) | Rodar igual em qualquer maquina e isolar o PySpark offline |
| MapReduce / Spark | Python/PySpark (RDD, Structured Streaming e Spark SQL) | Cobrir cada paradigma pedido: map/reduce no wordcount, micro-batches no stream, transformações de baixo nivel no rdd e consultas sobre Parquet no sql |
| NoSQL | JSON documental + repositorio | Catalogo de produtos se encaixa bem em documento e facilita a validaçao de round-trip |
| ML e NLP | scikit-learn e lexico controlado | Reprodutibilidade exata na amostra (`DecisionTreeClassifier`) e analise de sentimento simples e transparente nas reviews |
| DW e API | Modelo estrela (SQL) + servidor HTTP em Python | Separar camada analitica (ranking de categorias) e servir os arquivos prontos em memoria sem dependencias extras |
| Nuvem | Terraform + S3 + AWS Glue 4.0 + Crawler + Athena | Infra reproduzivel (com `terraform destroy` no fim) e procesamento serverless desacoplado do armazenamento |


##5. Arquitetura

![Arquitetura da plataforma](img/arquitetura.png)

A arquiteura foi dividida entre o ambiente local no Docker e a parte em nuvem no AWS Academy Learner Lab:

- **Local (Docker):** todos os 11 estagios rodam offline usando `data/amostra/`. A API local tambem sobe ali na porta 8000 carregando os arquivos ja gerados (`revenue_by_category.csv`, `top_categories.csv`, `dashboard_dataset.csv`, `pipeline_summary.json`) apenas pra leitura.
- **Reuso do script PySpark:** o job de ETL em `aws-lab/job/` aceita caminhos locais e `s3://`, entao da pra testar as regras antes de rodar na AWS.
- **Medallion no S3:**
  * `raw/`: arquivos brutos gerados em escala.
  * `silver/` e `quarentena/`: o Glue 4.0 aplica tipagem, tira duplicados por `event_id` e valida nulos, `event_type` e preço positivo. O que ta certo vai em Parquet pra `silver/` e o que falhar vai pra `quarentena/` com o motivo do erro.
  * `gold/`: tabelas analiticas prontas em Parquet pra serem catalogadas pelo Glue Crawler e consultadas no Athena.
- **Restrições do Learner Lab:** a `LabRole` é passada por variavel externa (sem versionar) porque nao pode criar role IAM no Lab. E como a SCP bloqueia `aws_s3_bucket` direto no Terraform, o bucket privado precisa ser criado por uma alternativa suportada pelo Lab.

### Ajustes feitos depois da implementação
Depois que tudo foi implementado e rodado no Lab, ficaram alguns ajustes praticos em relação ao desenho inicial:
- O bucket S3 no Terraform foi feito com `terraform_data` + `local-exec` chamando AWS CLI (`create-bucket`, bloqueio de acesso publico, criptografia e `s3 rb --force` no destroy).
- Na camada `gold/`, alem das tabelas agregadas (`receita_por_categoria` e `funil_por_categoria_marca`), o job passou a salvar `eventos_enriquecidos` em duas versões (uma flat com `repartition(4)` e outra particionada por `event_type` e `category`) pra comparar volume escaneado e tempo no Athena.
- No `pipeline` local, compartilhamos a mesma `SparkSession` entre `stream`, `rdd` e `sql` pra ficar mais rapido, e a API foi feita com `ThreadingHTTPServer` da biblioteca padrão do Python.

## 6. Riscos

- **Sessão do Learner Lab expirando (~4h) ou bloqueio de SCP:** testar Terraform (`fmt`, `validate`) e o job PySpark localmente primeiro, rodar na AWS com volume menor antes dos 5M e sempre rodar `terraform destroy` ao terminar.
- **Diferença Windows x Linux no container:** garantir LF (`\n`) no `run.sh`, usar so caminhos relativos e validar tudo dentro do Docker offline.
- **Erro nos contratos de saida:** arquivos `part-*` do Spark no lugar de CSV unico, casas decimais erradas ou JSON sem ordenação. Mitigar centralizando a escrita e criando testes em `tests/`.
- **Data leakage no ML:** deixar `event_type_idx` entrar no treino. Mitigar fixando explicitamente a lista de features `["price", "price_ratio", "user_bucket"]`.
- **Vazar credenciais ou arquivos grandes no Git:** conferir `.gitignore` e `git status` antes de dar commit pra nao subir `terraform.tfvars`, `tfstate` ou o dataset de escala.


## 7. Cronograma
O projeto foi dividido em etapas incrementais com commits menores:

1. Planejamento e diagrama de arquitetura (`docs/planejamento.md` e `docs/img/arquitetura.png`).
2. Ambiente base com `Dockerfile`, estrutura de pastas (`src/`, `tests/`) e `run.sh`.
3. Implementação e testes dos 11 estagios locais da Parte A e registro em `docs/DECISOES.md`.
4. Parte B na nuvem: Terraform (`aws-lab/infra/`), job Glue (`aws-lab/job/`), teste local, execução no Learner Lab com 5M de eventos, benchmark no Athena e `terraform destroy`.
5. Documentação final da Parte C (`fundamentos.md`, `modelo-dimensional`, `visualizacao.md`, `analise.md`, `api.md`, `USO_DE_IA.md`) e validação final no container.
