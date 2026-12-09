# Regras de Validação da Camada Silver e Quarentena

Este documento detalha todas as regras de qualidade, tipagem e deduplicação
aplicadas pelo job PySpark [`aws-lab/job/etl_mercadofacil.py`](job/etl_mercadofacil.py)
na transição da camada **`raw/`** para a camada **`silver/`** (em Parquet colunar
com compressão Snappy), bem como o tratamento de registros rejeitados na pasta
**`quarentena/`**.

---

## Princípio geral de tratamento de rejeitados

1. A leitura da camada `raw/` é feita com **schema textual explícito** (`StringType`)
   para que valores malformados (ex.: `"abc"` em um campo numérico) não sejam
   convertidos silenciosamente em `NULL` pelo leitor JSON sem identificação de causa.
2. Cada registro é submetido a todas as regras de validação aplicáveis à sua tabela.
3. Registros que violam uma ou mais regras **não são descartados**: são gravados em
   Parquet em `quarentena/<tabela>/` preservando os campos originais acrescidos de:
   - `motivo_rejeicao`: lista de códigos de violação concatenados por `;` (ex.: `event_type_fora_do_dominio;preco_invalido`);
   - `tabela_origem`: nome da entidade (`events`, `products` ou `reviews`);
   - `processado_em`: timestamp UTC do processamento.
4. A deduplicação por chave primária ocorre após as validações de campo/tipo/domínio,
   garantindo que um registro corrompido nunca vença um registro válido com o mesmo ID.
   As ocorrências excedentes (`row_number() > 1`) também vão para `quarentena/<tabela>/`
   com motivo explícito de duplicata.

---

## 1. Regras para `events` (`raw/events.jsonl` → `silver/events/`)

Schema final da Silver: `event_id (STRING)`, `user_id (BIGINT)`, `product_id (BIGINT)`,
`event_type (STRING)`, `price (DOUBLE)`, `ts (BIGINT)`, `event_date (DATE)`.

| Código | Regra aplicada | Código em `motivo_rejeicao` | Ação |
|---|---|---|---|
| **R-EVT-01** | Nenhum campo obrigatório (`event_id`, `user_id`, `product_id`, `event_type`, `price`, `ts`) pode ser nulo ou string vazia após `trim`. | `campo_obrigatorio_nulo` | Quarentena |
| **R-EVT-02** | Conversão explícita válida para `user_id` (`BIGINT`), `product_id` (`BIGINT`), `price` (`DOUBLE`) e `ts` (`BIGINT`). | `tipo_invalido` | Quarentena |
| **R-EVT-03** | `event_type` deve pertencer ao domínio fechado `{"view", "add_to_cart", "purchase"}`. | `event_type_fora_do_dominio` | Quarentena |
| **R-EVT-04** | `price` deve ser número finito estritamente positivo (`price > 0`, não `NaN`, não infinito). | `preco_invalido` | Quarentena |
| **R-EVT-05** | `ts` (epoch em segundos) deve ser estritamente positivo (`ts > 0`). | `timestamp_invalido` | Quarentena |
| **R-EVT-06** | Unicidade por `event_id`: ordenação determinística por `(ts ASC, product_id ASC, price ASC)` mantendo `row_number() == 1`. | `event_id_duplicado` | Mantém o 1º na Silver; excedentes em Quarentena |

---

## 2. Regras para `products` (`raw/products.json` → `silver/products/`)

Schema final da Silver: `product_id (BIGINT)`, `category (STRING)`, `brand (STRING)`,
`price (DOUBLE)`, `title (STRING)`.

| Código | Regra aplicada | Código em `motivo_rejeicao` | Ação |
|---|---|---|---|
| **R-PRD-01** | Nenhum campo obrigatório (`product_id`, `category`, `brand`, `price`, `title`) pode ser nulo ou vazio após `trim`. | `campo_obrigatorio_nulo` | Quarentena |
| **R-PRD-02** | Conversão explícita válida para `product_id` (`BIGINT`) e `price` (`DOUBLE`). | `tipo_invalido` | Quarentena |
| **R-PRD-03** | `price` deve ser finito e estritamente positivo (`price > 0`). | `preco_invalido` | Quarentena |
| **R-PRD-04** | Unicidade por `product_id`: ordenação determinística por `(category ASC, title ASC)` mantendo `row_number() == 1`. | `product_id_duplicado` | Mantém o 1º na Silver; excedentes em Quarentena |

---

## 3. Regras para `reviews` (`raw/reviews.jsonl` → `silver/reviews/`)

Schema final da Silver: `review_id (STRING)`, `product_id (BIGINT)`, `rating (INT)`,
`text (STRING)`.

| Código | Regra aplicada | Código em `motivo_rejeicao` | Ação |
|---|---|---|---|
| **R-REV-01** | Nenhum campo obrigatório (`review_id`, `product_id`, `rating`, `text`) pode ser nulo ou vazio após `trim`. | `campo_obrigatorio_nulo` | Quarentena |
| **R-REV-02** | Conversão explícita válida para `product_id` (`BIGINT`) e `rating` (`INT`). | `tipo_invalido` | Quarentena |
| **R-REV-03** | `rating` deve estar no intervalo fechado `1 <= rating <= 5`. | `rating_fora_do_dominio` | Quarentena |
| **R-REV-04** | Unicidade por `review_id`: ordenação determinística por `(product_id ASC, rating ASC)` mantendo `row_number() == 1`. | `review_id_duplicado` | Mantém o 1º na Silver; excedentes em Quarentena |

---

## 4. Derivação da Camada Gold (`silver/` → `gold/`)

A partir das tabelas validadas na Silver, o job materializa na camada `gold/` (Parquet Snappy):

1. **`gold/receita_por_categoria/`**: `INNER JOIN` entre `silver/events` (`event_type = 'purchase'`) e `silver/products` por `product_id`, agregando `revenue` (`ROUND(SUM(price), 2)` — idêntico ao estágio `sql`), `total_compras` e `ticket_medio`.
2. **`gold/funil_por_categoria_marca/`**: contagem de `views`, `add_to_cart`, `purchases`, `receita_total` e `taxa_conversao_pct` (`purchases / views * 100`) por `category` e `brand`.
3. **`gold/eventos_enriquecidos_flat/`** e **`gold/eventos_enriquecidos_particionado/`**: mesma tabela de eventos enriquecidos com `category` e `brand` armazenada em duas organizações físicas (Parquet plano vs. Parquet particionado por `event_type` e `category`) para medição comparativa de bytes escaneados e tempo no Amazon Athena.

