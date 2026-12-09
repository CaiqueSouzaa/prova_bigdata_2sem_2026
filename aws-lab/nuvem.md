# Plataforma de Dados em Nuvem — AWS Academy Learner Lab

Este documento registra a reprodução ponta a ponta, as adaptações às restrições
do **AWS Academy Learner Lab (`us-east-1`)**, o dimensionamento e custo estimado
para o cenário de **1 TB por base**, a comparação experimental de organização
física de dados no **Amazon Athena** e o desenho de **IAM de menor privilégio**
para produção.

---

## 0. Restrições do AWS Academy Learner Lab e contornos adotados

Toda a execução foi realizada na região **`us-east-1` (Norte da Virgínia)** sob
a sessão temporária `voclabs` e reutilizando a **`LabRole`** por ARN:

1. **Proibição de criação de roles e políticas IAM:** nenhuma role ou policy IAM
   é criada pelo Terraform. O ARN da `LabRole` pré-existente é injetado via
   variável `lab_role_arn` em `terraform.tfvars` (nunca versionado).
2. **Bloqueio por SCP do recurso nativo `aws_s3_bucket`:** no Learner Lab, o
   recurso nativo `aws_s3_bucket` do provider `hashicorp/aws` (`5.31.0`) é
   barrado por uma *Service Control Policy* (SCP). Como alternativa nativa do
   Terraform (sem providers externos), utilizamos `terraform_data`
   (`aws-lab/infra/main.tf`) com provisioners `local-exec` invocando diretamente
   a AWS CLI:
   - na criação: `aws s3api create-bucket` + `put-public-access-block` (todas as
     4 proteções de acesso público ativadas) + `put-bucket-encryption` (SSE-S3
     AES256 via `sse_s3.json`);
   - no `destroy`: `aws s3 rb s3://<bucket> --force --region us-east-1`, que
     esvazia todos os objetos das camadas (`raw/`, `silver/`, `quarentena/`,
     `gold/`, `scripts/`, `athena-results/`) e remove o bucket em uma única etapa.
3. **Encerramento do script Python no AWS Glue 4.0:** durante a validação
   inicial sobre volume reduzido (5.000 eventos), observamos que o runtime do
   Glue 4.0 captura `raise SystemExit(0)` como falha (`Error: SystemExit: 0`)
   mesmo após gravar todas as tabelas `silver/` e `gold/`. Ajustamos o ponto de
   entrada de `aws-lab/job/etl_mercadofacil.py` para encerrar naturalmente com
   `main()`, resultando em `SUCCEEDED` na execução completa de 5 milhões de eventos.

---

## 1. Reprodução completa (do zero ao `terraform destroy`)

### 1.1 Pré-requisitos

- Credenciais temporárias do Learner Lab em `~/.aws/credentials` (região `us-east-1`);
- `terraform` (>= 1.5), `aws` CLI v2 e Docker (com a imagem construída a partir do `Dockerfile` da raiz).

### 1.2 Passo a passo na ordem exata

```bash
# 1. Confirmar identidade na sessão do Learner Lab (us-east-1)
aws sts get-caller-identity --region us-east-1
aws iam get-role --role-name LabRole --query Role.Arn --output text --region us-east-1

# 2. (Opcional) Validar o job ETL localmente no container Docker sem AWS
docker run --rm --network none mercadofacil-bigdata:latest /app/aws-lab/scripts/executar_local.sh 2000

# 3. Preparar terraform.tfvars a partir do modelo (NUNCA versionar terraform.tfvars)
cp aws-lab/infra/terraform.tfvars.example aws-lab/infra/terraform.tfvars
# Edite lab_role_arn e bucket_name com os valores da sua conta

# 4. Validar e provisionar a infraestrutura Terraform (provider aws = 5.31.0)
terraform -chdir=aws-lab/infra fmt -check
terraform -chdir=aws-lab/infra init
terraform -chdir=aws-lab/infra validate
terraform -chdir=aws-lab/infra plan
terraform -chdir=aws-lab/infra apply -auto-approve
```

**Passo 5 — Gerar o dataset em escala (5.000.000 eventos, seed 42) em ambiente virtual (`venv`)** *(NÃO versionar `aws-lab/data/` nem `.venv/`)*:

**Linux (Bash):**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala
deactivate
```

**Windows (PowerShell):**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala
deactivate
```

```bash
# 6. Enviar camada raw/ ao S3, executar Glue Job 4.0 e rodar Glue Crawler
# Linux
./aws-lab/scripts/executar_pipeline_aws.sh \
  <seu-bucket> \
  mercadofacil-etl-medallion \
  mercadofacil-gold-crawler \
  aws-lab/data/escala

# Windows
./aws-lab/scripts/executar_pipeline_aws.sh <seu-bucket> mercadofacil-etl-medallion mercadofacil-gold-crawler aws-lab/data/escala

# 7. Conferir o volume enviado no S3
aws s3 ls s3://<seu-bucket>/raw/ --recursive --human-readable --summarize --region us-east-1

# 8. Consultar as tabelas gold no Amazon Athena usando as queries de:
#    aws-lab/scripts/consultas_athena.sql (OutputLocation: s3://<seu-bucket>/athena-results/)

# 9. Encerrar a sessão removendo todos os recursos e esvaziando o bucket
terraform -chdir=aws-lab/infra destroy -auto-approve
aws s3 ls --region us-east-1
```

---

## 2. Custo e dimensionamento

### 2.1 Dimensionamento medido no AWS Glue 4.0 (5.000.000 de eventos)

- **Configuração escolhida:** `worker_type = "G.1X"` (1 DPU = 4 vCPUs, 16 GB RAM, 64 GB disco) com `number_of_workers = 2` (total de **2 DPUs**, o menor dimensionamento válido no Glue 4.0).
- **Por que 2 workers `G.1X`:** o volume bruto processado pelo ETL (`events.jsonl` 623,7 MiB + `products.json` 33,6 MiB + `reviews.jsonl` 143,5 MiB = **800,8 MiB** de texto JSON) cabe confortavelmente na memória agregada de 1 executor + 1 driver `G.1X` sem *spill* excessivo em disco, evitando pagar por DPUs ociosas (`G.2X` ou 5+ workers teriam alto percentual de tempo gasto apenas na inicialização do cluster).
- **Medições reais obtidas na execução `jr_3750abc6...` (`SUCCEEDED`):**
  - Tempo de partida (*start-up*): **8 s**;
  - Tempo total de execução: **256 s** (4 min 16 s);
  - Consumo faturável reportado pelo Glue: **513 DPU-segundos = 0,1425 DPU-hora**;
  - Compressão real `raw` (800,8 MiB JSON/JSONL) → `silver` (**141,6 MiB** Parquet Snappy): **redução de 82,3% (5,66× menor)**;
  - Camada `gold` gerada: **230,7 MiB** (21 objetos: `receita_por_categoria` 1,4 KiB, `funil_por_categoria_marca` 2,9 KiB, `eventos_enriquecidos_flat` 127,2 MiB e `eventos_enriquecidos_particionado` 103,5 MiB).

### 2.2 Estimativa de custo ponta a ponta para 1 TB por base (4 TB brutos)

#### Fontes de preços públicos (região `us-east-1`, consultados em 08/12/2026)

| Serviço AWS | Preço unitário (`us-east-1`) | Fonte oficial |
|---|---:|---|
| **Amazon S3 Standard** (armazenamento, 0–50 TB) | \$0,023 / GB-mês | [AWS S3 Pricing](https://aws.amazon.com/s3/pricing/) |
| **Amazon S3** (requisições `PUT/POST/LIST` \| `GET`) | \$0,005 / 1.000 \| \$0,0004 / 1.000 | [AWS S3 Pricing](https://aws.amazon.com/s3/pricing/) |
| **AWS Glue ETL (Glue 4.0 Standard)** | \$0,44 / DPU-hora | [AWS Glue Pricing](https://aws.amazon.com/glue/pricing/) |
| **AWS Glue Crawler** | \$0,44 / DPU-hora (mín. 10 min/run) | [AWS Glue Pricing](https://aws.amazon.com/glue/pricing/) |
| **AWS Glue Data Catalog** | Gratuito até 1M objetos e 1M req./mês | [AWS Glue Pricing](https://aws.amazon.com/glue/pricing/) |
| **Amazon Athena** | \$5,00 / TB escaneado (mín. 10 MB/query) | [AWS Athena Pricing](https://aws.amazon.com/athena/pricing/) |
| **Amazon CloudWatch Logs** (ingestão \| armazenamento) | \$0,50 / GB \| \$0,03 / GB-mês | [AWS CloudWatch Pricing](https://aws.amazon.com/cloudwatch/pricing/) |

#### Premissas declaradas

1. **Volume bruto (`raw/`):** 4 bases (`events`, `products`, `reviews`, `features`) com **1 TB (1.024 GB) cada** = **4 TB (`4.096 GB`)** armazenados com retenção de 30 dias.
2. **Volume derivado nas camadas processadas** (usando a taxa real medida de 0,177 para JSON→Parquet Snappy nas 3 bases textuais e fator 1,0 para `features` já em Parquet):
   - `silver/`: `3 × 1.024 GB × 0,18 + 1.024 GB = 1.577 GB` (~1,54 TB);
   - `gold/`: `eventos_enriquecidos_particionado` (~`205 GB`, proporção real 103,5 MiB / 623,7 MiB ≈ 0,166 aplicada a 1 TB de eventos + enriquecimento) + tabelas agregadas (`receita_por_categoria`, `funil_por_categoria_marca`, ~`50 GB`) = **255 GB**;
   - `quarentena/` + `athena-results/` + `tmp/`: **50 GB**;
   - **Total em S3 Standard:** `4.096 + 1.577 + 255 + 50 = 5.978 GB` (~5,84 TB).
3. **Extrapolação de processamento no Glue ETL:**
   - Na medição real, 0,782 GiB (800,8 MiB) de JSON/JSONL consumiram **0,131 DPU-h** de computação efetiva (descontados os 8 s de startup em 256 s totais), resultando em taxa empírica de **`0,168 DPU-h / GiB` (~172 DPU-h por TB)** de entrada textual;
   - Para **4 TB acumulados no mês** (3 TB JSON/JSONL a 172 DPU-h/TB = 516 DPU-h + 1 TB Parquet de `features` com parsing ~3× mais leve ≈ 57 DPU-h + overhead de *shuffle*/escrita `gold` ~100 DPU-h), estimamos **~673 DPU-h** para processar integralmente os 4 TB (ex.: cluster com 20 workers `G.2X` = 40 DPUs rodando ~16,8 h no acumulado mensal, seja em 1 carga completa/mês ou em 30 cargas diárias incrementais de ~136 GB/dia).
   - *(Referência crítica:* se o pipeline reprocessasse todos os 4 TB **diariamente** em *full refresh* sem carga incremental, o consumo saltaria para `30 × 673 = 20.190 DPU-h/mês`, custando **\$8.883,60/mês** apenas no Glue!)
4. **Glue Crawler:** 1 execução diária (30/mês) com 2 DPUs × 10 min mínimos = `30 × 2 × (10/60) = 10 DPU-h/mês`.
5. **Consultas no Amazon Athena:** **500 consultas analíticas/mês** sobre a camada `gold/` particionada (`eventos_enriquecidos_particionado`, 205 GB). Aplicando a fração real escaneada medida no benchmark (**1,78% do dataset** por consulta filtrada → `205 GB × 0,0178 = 3,65 GB/consulta`), o volume total escaneado é `500 × 3,65 GB = 1.825 GB ≈ 1,78 TB/mês`.
6. **CloudWatch Logs + requisições S3:** ~5 GB de logs ingeridos/mês e ~200 mil requisições S3 (`PUT`/`GET`/`LIST`).

#### Planilha de custo mensal estimado (cenário 4 TB/mês com ingestão incremental diária)

| Componente | Conta explícita | Custo mensal (USD) | Participação |
|---|---|---:|---:|
| **AWS Glue ETL (4.0)** | `673 DPU-h × $0,44` | **\$296,12** | **65,8%** |
| **Amazon S3 (armazenamento)** | `5.978 GB × $0,023` | **\$137,49** | **30,5%** |
| **Amazon Athena (consultas)** | `1,78 TB × $5,00` | **\$8,90** | **2,0%** |
| **AWS Glue Crawler** | `10 DPU-h × $0,44` | **\$4,40** | **1,0%** |
| **Amazon CloudWatch Logs** | `5 GB × $0,50 + 5 GB × $0,03` | **\$2,65** | **0,6%** |
| **Amazon S3 (requisições)** | `~100k PUT × $0,005/1k + ~100k GET × $0,0004/1k` | **\$0,54** | **0,1%** |
| **AWS Glue Data Catalog** | `< 1.000.000 objetos e requisições` (faixa gratuita) | **\$0,00** | **0,0%** |
| **TOTAL MENSAL ESTIMADO** | — | **\$450,10 / mês** | **100,0%** |

#### Componentes dominantes e plano de redução de custos

1. **AWS Glue ETL (65,8% do custo):** domina o orçamento porque o parsing de JSONL em texto plano é intensivo em CPU e qualquer *full refresh* multiplica o custo linearmente.
   - *O que mudar:* (a) adotar **AWS Glue Flex Execution** para cargas batch não críticas (`$0,29/DPU-h` vs. `$0,44/DPU-h` → **-34%**, caindo para \$195,17/mês); (b) ingerir a camada `raw/` já em Parquet/Avro ou JSON comprimido (Zstd/Gzip) e ativar **Glue Auto Scaling** + processamento estritamente incremental por `event_date` (Apache Iceberg / Job Bookmarks).
2. **Armazenamento S3 (30,5% do custo):** 68,5% do espaço está na camada `raw/` em texto plano.
   - *O que mudar:* política de **S3 Lifecycle** movendo `raw/` após 7–30 dias para **S3 Glacier Instant Retrieval** (`$0,004/GB-mês` → reduz o custo dos 4 TB `raw/` de \$94,21 para **\$16,38/mês**, economia de \$77,83/mês) e expiração automática de `tmp/` e `athena-results/` em 7 dias.
3. **Athena (2,0% com particionamento vs. 21%+ sem particionamento):** caso as mesmas 500 consultas/mês rodassem sobre a versão não particionada (`eventos_enriquecidos_flat`), cada consulta escanearia ~43 GB (`21,5 TB/mês` → **\$107,50/mês**, mais de 12× mais caro). Manter o particionamento e direcionar dashboards executivos para tabelas pré-agregadas (`receita_por_categoria`, `funil_por_categoria_marca`) mantém o custo do Athena residual.

---

## 3. Organização física dos dados — comparação no Amazon Athena

Testamos exatamente a mesma consulta analítica sobre a **mesma tabela** de 5.000.000 de eventos enriquecidos (`SELECT category, COUNT(*) AS qtd_compras, ROUND(SUM(price), 2) AS receita_eletronicos FROM ... WHERE event_type = 'purchase' AND category = 'eletronicos' GROUP BY category`):

| Organização física | Tabela no Athena | Arquivos / tamanho S3 | Volume escaneado | Tempo de execução (Console / API) | Resultado |
|---|---|---|---:|---:|---|
| **A. Parquet Snappy plano** (sem particionamento) | `eventos_enriquecidos_flat` | 4 arquivos / 127,2 MiB | **25,93 MB** (`27.194.783 B`) | **1.014 ms** / `1.162 ms` | `eletronicos`, `100.496`, `25.745.953,17` |
| **B. Parquet Snappy particionado** por `(event_type, category)` | `eventos_enriquecidos_particionado` | 15 partições / 103,5 MiB (alvo: 2,2 MiB) | **471,52 KB** (`482.837 B`) | **728 ms** / `991 ms` | `eletronicos`, `100.496`, `25.745.953,17` |
| **Diferença (B vs. A)** | — | -18,6% em disco (chaves movidas ao caminho) | **-98,22% (56,3× menor)** | **-28,2% mais rápido** no console | 100% idêntico |

### Por que a diferença ocorre

1. **Podagem de partições (*Partition Pruning*):** na Organização B, o Glue Data Catalog indexa os 15 prefixos Hive `event_type=<tipo>/category=<cat>/`. Ao avaliar `WHERE event_type = 'purchase' AND category = 'eletronicos'`, o Athena descarta 14 das 15 partições antes mesmo de abrir objetos no S3, lendo apenas o único arquivo de 2,2 MiB da partição alvo (enquanto na Organização A precisa inspecionar todos os 4 arquivos de 31,8 MiB).
2. **Eliminação de colunas de filtro (*Column Pruning* + metadados de partição):** na Organização B, `event_type` e `category` deixam de ser armazenadas fisicamente dentro do Parquet (são derivadas do caminho da partição), de modo que o Athena lê **apenas a coluna `price`** (471,52 KB comprimidos em Snappy) para calcular `COUNT(*)` e `SUM(price)`. Na Organização A, o motor precisa ler as colunas `event_type`, `category` e `price` em todos os 5 milhões de registros (25,93 MB).
3. **Menor custo e menor latência de I/O em escala:** como o Athena cobra \$5,00 por TB escaneado, essa redução de **56,3×** no volume lido traduz-se diretamente em economia de ~98% em consultas filtradas sobre bases de terabytes.

---

## 4. IAM de menor privilégio (desenho teórico para produção)

> *Atenção:* nenhuma role ou política IAM foi criada no AWS Academy Learner Lab (conforme restrição do ambiente). O desenho abaixo especifica exatamente as permissões mínimas que substituiriam a `LabRole` genérica em produção.

### 4.1 Trust Policy (quem pode assumir a role)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Service": "glue.amazonaws.com" },
      "Action": "sts:AssumeRole"
    }
  ]
}
```

### 4.2 Permissions Policy (menor privilégio por prefixo e recurso)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListarPrefixosDoBucket",
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": "arn:aws:s3:::mercadofacil-datalake-prod",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "raw/*",
            "scripts/*",
            "silver/*",
            "quarentena/*",
            "gold/*",
            "tmp/*"
          ]
        }
      }
    },
    {
      "Sid": "LeituraSomenteRawEScripts",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": [
        "arn:aws:s3:::mercadofacil-datalake-prod/raw/*",
        "arn:aws:s3:::mercadofacil-datalake-prod/scripts/*"
      ]
    },
    {
      "Sid": "LeituraEscritaCamadasProcessadas",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::mercadofacil-datalake-prod/silver/*",
        "arn:aws:s3:::mercadofacil-datalake-prod/quarentena/*",
        "arn:aws:s3:::mercadofacil-datalake-prod/gold/*",
        "arn:aws:s3:::mercadofacil-datalake-prod/tmp/*"
      ]
    },
    {
      "Sid": "GlueCatalogRestritoAoBancoGold",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetTable",
        "glue:GetTables",
        "glue:CreateTable",
        "glue:UpdateTable",
        "glue:BatchCreatePartition",
        "glue:GetPartition",
        "glue:GetPartitions"
      ],
      "Resource": [
        "arn:aws:glue:us-east-1:<CONTA>:catalog",
        "arn:aws:glue:us-east-1:<CONTA>:database/mercadofacil_gold_db",
        "arn:aws:glue:us-east-1:<CONTA>:table/mercadofacil_gold_db/*"
      ]
    },
    {
      "Sid": "LogsCloudWatchDoGlue",
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "arn:aws:logs:us-east-1:<CONTA>:log-group:/aws-glue/jobs/*:*"
    }
  ]
}
```

**Garantias deste desenho:** a camada `raw/` é estritamente somente leitura para o job (impede sobrescrita ou remoção acidental dos dados brutos), a escrita fica confinada a `silver/`, `quarentena/`, `gold/` e `tmp/`, o Glue Data Catalog fica restrito ao banco `mercadofacil_gold_db` e os logs ficam isolados ao grupo `/aws-glue/jobs/*`.

---

## 5. Evidências registradas (`aws-lab/evidencias/`)

Todas as evidências possuem data/hora visíveis, região `us-east-1` (Norte da Virgínia) e ID da conta/credenciais mascarados:

| # | Item exigido | Arquivo de evidência |
|---|---|---|
| **1** | `aws sts get-caller-identity` (sessão `voclabs` + `LabRole`) | `evidencias/01_sts_caller_identity.png` *(adicionar print do terminal)* |
| **2** | `terraform apply` concluído (5 recursos criados) | `evidencias/02_terraform_apply.png` *(adicionar print do terminal)* |
| **3** | Dataset em escala no S3 (`aws s3 ls --summarize`, 7 objetos / 938,7 MiB) | `evidencias/03_s3_dataset_escala.png` *(adicionar print do terminal)* |
| **4** | Glue Job 4.0 em `SUCCEEDED` (`256 s`, `0,1425 DPU-h`, `2 G.1X`) | [`evidencias/04_glue_job_succeeded.png`](evidencias/04_glue_job_succeeded.png) e [`evidencias/04a_glue_job_monitoring.png`](evidencias/04a_glue_job_monitoring.png) |
| **5** | Consulta no Athena sobre a camada `gold/` (receita, funil e benchmark físico) | [`evidencias/05_athena_receita_por_categoria.png`](evidencias/05_athena_receita_por_categoria.png), [`evidencias/05b_athena_funil_categoria_marca.png`](evidencias/05b_athena_funil_categoria_marca.png), [`evidencias/05c_athena_benchmark_flat.png`](evidencias/05c_athena_benchmark_flat.png), [`evidencias/05d_athena_benchmark_particionado.png`](evidencias/05d_athena_benchmark_particionado.png) |
| **6** | `terraform destroy` concluído (5 recursos destruídos e bucket removido) | `evidencias/06_terraform_destroy.png` *(adicionar print do terminal)* |

