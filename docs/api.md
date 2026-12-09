# Documentação da API Local de Consulta — MercadoFacil

O estágio `api` expõe os indicadores pré-calculados do pipeline da MercadoFacil
por meio de um serviço HTTP/1.1 concorrente (`http.server.ThreadingHTTPServer` em
`src/stages/api.py`), **somente leitura**, sem dependências externas e compatível
com execução offline dentro do container Docker.

---

## 1. Como subir a API

### 1.1 Pré-requisito (diretório de entrada)

A API recebe em `--input` um diretório contendo os quatro artefatos gerados pelos
estágios anteriores:

- `revenue_by_category.csv` (estágio `sql`)
- `top_categories.csv` (estágio `dw`)
- `dashboard_dataset.csv` (estágio `viz`)
- `pipeline_summary.json` (estágio `pipeline`)

Todos os arquivos são lidos e validados na inicialização (< 0,2 s; limite máximo
exigido: 30 s). Se algum arquivo obrigatório estiver ausente, o processo encerra
imediatamente com código de saída diferente de `0`.

### 1.2 Executando diretamente via `run.sh`

```bash
# Porta padrão (8000), escutando em 0.0.0.0
./run.sh api --input /caminho/para/saidas

# Porta customizada
./run.sh api --input /caminho/para/saidas --port 8080
```

### 1.3 Executando dentro do container Docker (offline)

```bash
# 1. Gerar os artefatos de entrada no container e subir a API na porta 8000
docker run --rm -p 8000:8000 mercadofacil-bigdata:latest bash -c '
  mkdir -p /tmp/out &&
  /app/run.sh sql --input /app/data/amostra --output /tmp/out/revenue_by_category.csv &&
  /app/run.sh dw --input /tmp/out/revenue_by_category.csv --output /tmp/out/top_categories.csv &&
  /app/run.sh viz --input /tmp/out/top_categories.csv --output /tmp/out/dashboard_dataset.csv &&
  /app/run.sh pipeline --input /app/data/amostra --output /tmp/out/pipeline_summary.json &&
  exec /app/run.sh api --input /tmp/out --port 8000
'
```

O servidor atende requisições concorrentes em primeiro plano até receber `SIGINT`
ou `SIGTERM`, quando encerra graciosamente.

---

## 2. Contrato de Endpoints

Todas as respostas utilizam:
- `Content-Type: application/json; charset=utf-8`
- Codificação UTF-8 (`ensure_ascii=False`)
- Chaves JSON em **ordem alfabética** (`sort_keys=True`)

| Método | Caminho | Status | Descrição |
|---|---|---:|---|
| `GET` | `/health` | `200` | Verifica se o serviço está pronto para receber consultas. |
| `GET` | `/receita-por-categoria` | `200` | Lista todas as categorias e receitas (`"0.00"`), ordenadas por `category` crescente. |
| `GET` | `/receita-por-categoria/{categoria}` | `200` / `404` | Retorna o objeto da categoria solicitada ou `404` se não existir. |
| `GET` | `/top-categorias` | `200` | Retorna o conteúdo de `dashboard_dataset.csv` ordenado por `rank` crescente (`rank` inteiro; `revenue` e `pct_share` strings com 2 casas decimais). |
| `GET` | `/resumo` | `200` | Retorna o conteúdo integral de `pipeline_summary.json`. |

### Regras de erro padronizadas

| Situação | Status HTTP | Cabeçalhos extras | Corpo JSON |
|---|---:|---|---|
| Categoria inexistente ou rota desconhecida | `404 Not Found` | — | `{"erro": "<mensagem descritiva>"}` |
| Método diferente de `GET` em rota válida (`POST`, `PUT`, `DELETE`, `PATCH`, `OPTIONS`, `HEAD`) | `405 Method Not Allowed` | `Allow: GET` | `{"erro": "Método <METODO> não permitido para <CAMINHO>."}` |

---

## 3. Exemplos de requisição e resposta (sobre `data/amostra/`)

### 3.1 `GET /health`

```bash
curl -i http://localhost:8000/health
```

```json
{"status": "ok"}
```

### 3.2 `GET /receita-por-categoria`

```bash
curl -s http://localhost:8000/receita-por-categoria
```

```json
[
  {"category": "eletronicos", "revenue": "679.58"},
  {"category": "livros", "revenue": "885.52"},
  {"category": "moda", "revenue": "251.16"}
]
```

### 3.3 `GET /receita-por-categoria/{categoria}` (sucesso e `404`)

```bash
# Categoria existente (200 OK)
curl -s http://localhost:8000/receita-por-categoria/livros
```

```json
{"category": "livros", "revenue": "885.52"}
```

```bash
# Categoria inexistente (404 Not Found)
curl -i http://localhost:8000/receita-por-categoria/esporte
```

```json
{"erro": "Categoria não encontrada: 'esporte'."}
```

### 3.4 `GET /top-categorias`

```bash
curl -s http://localhost:8000/top-categorias
```

```json
[
  {"category": "livros", "pct_share": "48.76", "rank": 1, "revenue": "885.52"},
  {"category": "eletronicos", "pct_share": "37.42", "rank": 2, "revenue": "679.58"},
  {"category": "moda", "pct_share": "13.83", "rank": 3, "revenue": "251.16"}
]
```

### 3.5 `GET /resumo`

```bash
curl -s http://localhost:8000/resumo
```

```json
{
  "categorias_ranqueadas": ["livros", "eletronicos", "moda"],
  "event_counts": {"add_to_cart": 14, "purchase": 6, "view": 40},
  "ml_accuracy": 0.9444,
  "products_por_categoria": {"eletronicos": 4, "livros": 3, "moda": 3},
  "sentiment_counts": {"neg": 10, "neu": 3, "pos": 2},
  "top_category": "livros",
  "usuarios_com_receita": 6
}
```

### 3.6 Erros `404` e `405`

```bash
# Caminho inexistente (404 Not Found)
curl -i http://localhost:8000/nao-existe
```

```json
{"erro": "Caminho não encontrado: /nao-existe."}
```

```bash
# Método não permitido (405 Method Not Allowed, Allow: GET)
curl -i -X POST http://localhost:8000/health
```

```json
{"erro": "Método POST não permitido para /health."}
```

---

## 4. Testes automatizados da API

A cobertura da API está em [`tests/test_bloco3_dw_viz_pipeline_api.py`](../tests/test_bloco3_dw_viz_pipeline_api.py), validando:
- todos os 5 endpoints e tipos/ordenação JSON;
- tratamento de `404` (categoria e rota inexistentes) e `405` (`POST`, `PUT`, `DELETE`, `PATCH`);
- atendimento concorrente de 20 requisições simultâneas via `ThreadPoolExecutor`;
- falha imediata na inicialização quando falta algum arquivo de entrada obrigatório.

