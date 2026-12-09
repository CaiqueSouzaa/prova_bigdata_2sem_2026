# Guia de Execução com Docker — Plataforma MercadoFacil

Este documento explica como construir a imagem Docker do projeto e executar, de
forma reprodutível e offline, a suíte de testes, os 11 estágios da plataforma
(`run.sh`) e o job ETL Medallion local (`aws-lab`), com comandos para **Linux**
(Bash) e **Windows** (PowerShell).

---

## 1. O que a imagem contém

O [`Dockerfile`](../Dockerfile) na raiz do repositório constrói um ambiente
autocontido com:

- **Sistema base:** `python:3.10-slim-bookworm` (Debian 12)
- **Python:** 3.10 com as dependências fixadas em [`requirements.txt`](../requirements.txt) (`pyspark==3.5.1`, `pytest==8.2.2`, `hypothesis==6.168.0`, `numpy==1.26.4`, `pandas==2.2.2`, `pyarrow==15.0.2`, `scikit-learn==1.4.2`)
- **Java:** `openjdk-17-jdk-headless` (`JAVA_HOME=/usr/lib/jvm/java-17`, com `java` e `javac`) + `procps`
- **Rede Spark local:** `SPARK_LOCAL_IP=127.0.0.1` (permite executar PySpark sem rede com `--network none`)
- **Scripts normalizados:** `/app/run.sh` e `/app/aws-lab/scripts/*.sh` convertidos para LF e com permissão executável (`+x`)

O arquivo [`.dockerignore`](../.dockerignore) exclui `.git/`, caches locais,
`.env`, `.aws/`, `aws-lab/data/` e artefatos do Terraform (`.terraform/`,
`*.tfstate*`, `*.tfvars`) do contexto de build.

---

## 2. Pré-requisitos

- **Linux:** Docker Engine em execução (adicione seu usuário ao grupo `docker` ou prefixe os comandos com `sudo`).
- **Windows:** Docker Desktop em execução (backend WSL 2 recomendado) e terminal PowerShell.
- Acesso à internet **apenas durante o `docker build`** (para baixar a imagem base, JDK 17 e pacotes Python). Toda execução posterior funciona **totalmente offline** (`--network none`) e sem credenciais AWS.

---

## 3. Build da imagem

Na raiz do repositório, execute o mesmo comando em ambos os sistemas:

**Linux (Bash):**

```bash
docker build -t mercadofacil-bigdata:latest .
```

**Windows (PowerShell):**

```powershell
docker build -t mercadofacil-bigdata:latest .
```

> **Dica:** o primeiro build leva alguns minutos devido ao download do OpenJDK 17 e do `pyspark==3.5.1`. Rebuilds após alterações de código aproveitam o cache das camadas de sistema e `pip`.

### Verificar versões instaladas no container

**Linux (Bash):**

```bash
docker run --rm --network none mercadofacil-bigdata:latest bash -c 'python3 --version && java -version && javac -version && pip freeze | grep pyspark'
```

**Windows (PowerShell):**

```powershell
docker run --rm --network none mercadofacil-bigdata:latest bash -c 'python3 --version && java -version && javac -version && pip freeze | grep pyspark'
```

---

## 4. Executar a suíte de testes automatizados (`pytest`)

Rode todos os testes (38 casos cobrindo os 11 estágios, CLI/IO, concorrência da
API e o job ETL local de `aws-lab`) sem acesso à rede:

**Linux (Bash):**

```bash
docker run --rm --network none mercadofacil-bigdata:latest pytest -v
```

**Windows (PowerShell):**

```powershell
docker run --rm --network none mercadofacil-bigdata:latest pytest -v
```

---

## 5. Executar os estágios via `run.sh`

Todos os estágios seguem a interface obrigatória:

```bash
/app/run.sh <estagio> --input <entrada> --output <saida>
```

Exceção: o estágio `api` recebe um diretório em `--input` e uma porta opcional
(`--port`, padrão `8000`), sem `--output`.

### 5.1 Resumo dos estágios em lote (sobre `data/amostra/`)

| Estágio | Entrada (`--input`) | Saída (`--output`) |
|---|---|---|
| `wordcount` | `/app/data/amostra/titles.txt` | `wordcount.csv` |
| `stream` | `/app/data/amostra/events.jsonl` | `event_counts.csv` |
| `nosql` | `/app/data/amostra/products.json` | `catalog_query.json` |
| `rdd` | `/app/data/amostra/events.jsonl` | `revenue_by_user.csv` |
| `sql` | `/app/data/amostra` (diretório) | `revenue_by_category.csv` |
| `ml` | `/app/data/amostra/features.parquet` | `ml_metrics.json` |
| `nlp` | `/app/data/amostra/reviews.jsonl` | `sentiment.csv` |
| `dw` | `revenue_by_category.csv` (saída de `sql`) | `top_categories.csv` |
| `viz` | `top_categories.csv` (saída de `dw`) | `dashboard_dataset.csv` |
| `pipeline` | `/app/data/amostra` (diretório) | `pipeline_summary.json` |

### 5.2 Executar um único estágio (exemplo: `wordcount`)

**Linux (Bash):**

```bash
mkdir -p ./out_docker
docker run --rm --network none -v "$(pwd)/out_docker:/out" mercadofacil-bigdata:latest \
  /app/run.sh wordcount --input /app/data/amostra/titles.txt --output /out/wordcount.csv
cat ./out_docker/wordcount.csv
```

**Windows (PowerShell):**

```powershell
New-Item -ItemType Directory -Force -Path .\out_docker | Out-Null
docker run --rm --network none -v "${PWD}\out_docker:/out" mercadofacil-bigdata:latest /app/run.sh wordcount --input /app/data/amostra/titles.txt --output /out/wordcount.csv
Get-Content .\out_docker\wordcount.csv
```

### 5.3 Executar todos os estágios em sequência (offline e gravando no host)

**Linux (Bash):**

```bash
mkdir -p ./out_docker
docker run --rm --network none -v "$(pwd)/out_docker:/out" mercadofacil-bigdata:latest bash -c '
  set -euo pipefail
  /app/run.sh wordcount --input /app/data/amostra/titles.txt       --output /out/wordcount.csv
  /app/run.sh stream    --input /app/data/amostra/events.jsonl     --output /out/event_counts.csv
  /app/run.sh nosql     --input /app/data/amostra/products.json    --output /out/catalog_query.json
  /app/run.sh rdd       --input /app/data/amostra/events.jsonl     --output /out/revenue_by_user.csv
  /app/run.sh sql       --input /app/data/amostra                  --output /out/revenue_by_category.csv
  /app/run.sh ml        --input /app/data/amostra/features.parquet --output /out/ml_metrics.json
  /app/run.sh nlp       --input /app/data/amostra/reviews.jsonl    --output /out/sentiment.csv
  /app/run.sh dw        --input /out/revenue_by_category.csv       --output /out/top_categories.csv
  /app/run.sh viz       --input /out/top_categories.csv            --output /out/dashboard_dataset.csv
  /app/run.sh pipeline  --input /app/data/amostra                  --output /out/pipeline_summary.json
  ls -la /out
'
```

**Windows (PowerShell):**

```powershell
New-Item -ItemType Directory -Force -Path .\out_docker | Out-Null
docker run --rm --network none -v "${PWD}\out_docker:/out" mercadofacil-bigdata:latest bash -c 'set -euo pipefail; /app/run.sh wordcount --input /app/data/amostra/titles.txt --output /out/wordcount.csv; /app/run.sh stream --input /app/data/amostra/events.jsonl --output /out/event_counts.csv; /app/run.sh nosql --input /app/data/amostra/products.json --output /out/catalog_query.json; /app/run.sh rdd --input /app/data/amostra/events.jsonl --output /out/revenue_by_user.csv; /app/run.sh sql --input /app/data/amostra --output /out/revenue_by_category.csv; /app/run.sh ml --input /app/data/amostra/features.parquet --output /out/ml_metrics.json; /app/run.sh nlp --input /app/data/amostra/reviews.jsonl --output /out/sentiment.csv; /app/run.sh dw --input /out/revenue_by_category.csv --output /out/top_categories.csv; /app/run.sh viz --input /out/top_categories.csv --output /out/dashboard_dataset.csv; /app/run.sh pipeline --input /app/data/amostra --output /out/pipeline_summary.json; ls -la /out'
```

> **Lembrete:** remova `./out_docker` após inspecionar os arquivos ou evite adicioná-lo ao Git.

### 5.4 Validar execução a partir de outro diretório (`--workdir /tmp`)

O `run.sh` resolve a raiz do repositório automaticamente e funciona de qualquer
diretório:

**Linux (Bash):**

```bash
docker run --rm --network none --workdir /tmp mercadofacil-bigdata:latest \
  /app/run.sh pipeline --input /app/data/amostra --output /tmp/pipeline_summary.json
```

**Windows (PowerShell):**

```powershell
docker run --rm --network none --workdir /tmp mercadofacil-bigdata:latest /app/run.sh pipeline --input /app/data/amostra --output /tmp/pipeline_summary.json
```

### 5.5 Shell interativo dentro do container

Para explorar ou rodar estágios manualmente:

**Linux (Bash):**

```bash
docker run --rm -it --network none mercadofacil-bigdata:latest bash
```

**Windows (PowerShell):**

```powershell
docker run --rm -it --network none mercadofacil-bigdata:latest bash
```

---

## 6. Subir e testar o estágio `api`

Para acessar a API pelo navegador ou terminal da sua máquina, mapeie a porta com
`-p 8000:8000` (sem `--network none`):

**Linux (Bash):**

```bash
docker run --rm -p 8000:8000 mercadofacil-bigdata:latest bash -c '
  set -euo pipefail
  mkdir -p /tmp/out
  /app/run.sh sql      --input /app/data/amostra               --output /tmp/out/revenue_by_category.csv
  /app/run.sh dw       --input /tmp/out/revenue_by_category.csv --output /tmp/out/top_categories.csv
  /app/run.sh viz      --input /tmp/out/top_categories.csv     --output /tmp/out/dashboard_dataset.csv
  /app/run.sh pipeline --input /app/data/amostra               --output /tmp/out/pipeline_summary.json
  exec /app/run.sh api --input /tmp/out --port 8000
'
```

**Windows (PowerShell):**

```powershell
docker run --rm -p 8000:8000 mercadofacil-bigdata:latest bash -c 'set -euo pipefail; mkdir -p /tmp/out; /app/run.sh sql --input /app/data/amostra --output /tmp/out/revenue_by_category.csv; /app/run.sh dw --input /tmp/out/revenue_by_category.csv --output /tmp/out/top_categories.csv; /app/run.sh viz --input /tmp/out/top_categories.csv --output /tmp/out/dashboard_dataset.csv; /app/run.sh pipeline --input /app/data/amostra --output /tmp/out/pipeline_summary.json; exec /app/run.sh api --input /tmp/out --port 8000'
```

### Consultar os endpoints (em outro terminal)

**Linux (Bash):**

```bash
curl -s http://localhost:8000/health
curl -s http://localhost:8000/receita-por-categoria
curl -s http://localhost:8000/receita-por-categoria/livros
curl -s http://localhost:8000/top-categorias
curl -s http://localhost:8000/resumo
```

**Windows (PowerShell):**

```powershell
curl.exe -s http://localhost:8000/health
curl.exe -s http://localhost:8000/receita-por-categoria
curl.exe -s http://localhost:8000/receita-por-categoria/livros
curl.exe -s http://localhost:8000/top-categorias
curl.exe -s http://localhost:8000/resumo
```

*(Alternativa nativa do PowerShell: `Invoke-RestMethod http://localhost:8000/health`.)*

Para detalhes completos do contrato HTTP, consulte [`docs/api.md`](api.md).
Pressione `Ctrl+C` no terminal do container para encerrar o servidor
graciosamente.

---

## 7. Executar localmente o job ETL Medallion (`aws-lab`)

O job PySpark de [`aws-lab/job/etl_mercadofacil.py`](../aws-lab/job/etl_mercadofacil.py)
pode ser validado localmente dentro do container (sem AWS), gerando um volume
reduzido e executando as camadas `raw` -> `silver` (+ `quarentena`) -> `gold`:

**Linux (Bash):**

```bash
# Sintaxe: executar_local.sh [VOLUME_EVENTOS] [DIRETORIO_SAIDA]
docker run --rm --network none mercadofacil-bigdata:latest \
  /app/aws-lab/scripts/executar_local.sh 2000 /tmp/mercadofacil_etl_local
```

**Windows (PowerShell):**

```powershell
# Sintaxe: executar_local.sh [VOLUME_EVENTOS] [DIRETORIO_SAIDA]
docker run --rm --network none mercadofacil-bigdata:latest /app/aws-lab/scripts/executar_local.sh 2000 /tmp/mercadofacil_etl_local
```

Ao final, o script lista as tabelas Parquet geradas em
`/tmp/mercadofacil_etl_local/gold`:
- `receita_por_categoria`
- `funil_por_categoria_marca`
- `eventos_enriquecidos_flat`
- `eventos_enriquecidos_particionado`

---

## 8. Solução de problemas comuns

### Avisos `UnknownHostException` do Log4j ao usar `--network none`
Ao executar estágios PySpark com `--network none`, o Log4j do Spark pode
imprimir avisos `Could not determine local host name` no `stderr`. Isso é
esperado porque não há resolução DNS para o ID do container sem rede; como o
`Dockerfile` define `SPARK_LOCAL_IP=127.0.0.1`, o Spark executa e finaliza
normalmente com código de saída `0`.

### Scripts `.sh` sem permissão executável no Git
O `Dockerfile` garante automaticamente LF e `+x` dentro da imagem, mas para
manter o bit executável (`100755`) também no repositório Git:

**Linux (Bash):**

```bash
chmod +x run.sh aws-lab/scripts/executar_local.sh aws-lab/scripts/executar_pipeline_aws.sh
```

**Windows (PowerShell)** — o Git no Windows usa `core.filemode = false`, por isso use `update-index`:

```powershell
git update-index --chmod=+x run.sh aws-lab/scripts/executar_local.sh aws-lab/scripts/executar_pipeline_aws.sh
```

### Limpeza da imagem e diretório temporário local

**Linux (Bash):**

```bash
rm -rf ./out_docker
docker rmi mercadofacil-bigdata:latest
```

**Windows (PowerShell):**

```powershell
Remove-Item -Recurse -Force .\out_docker -ErrorAction SilentlyContinue
docker rmi mercadofacil-bigdata:latest
```
