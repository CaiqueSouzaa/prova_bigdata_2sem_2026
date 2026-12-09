# Modelo Dimensional — Data Warehouse da MercadoFacil

Este documento especifica o modelo dimensional (**Esquema Estrela / *Star Schema***)
proposto para o Data Warehouse analítico da **MercadoFacil**, alinhado aos
conceitos de Data Warehousing (esquema *schema-on-write* voltado a BI e consultas
OLAP) e às fontes de dados da plataforma (`events`, `products` e `reviews`).

O script DDL executável e a consulta analítica de negócio estão em
[`docs/modelo-dimensional.sql`](modelo-dimensional.sql).

---

## 1. Definição e justificativa do grão

### Tabela fato principal: `fato_evento_marketplace`
- **Grão:** **1 linha por evento atômico de navegação ou compra (`event_id`)**
  realizado por um usuário sobre um produto em um instante específico (`ts`).
- **Por que este grão:**
  1. Preserva o menor nível de detalhe disponível na origem (`events.jsonl` /
     `silver/events`), permitindo responder tanto a consultas financeiras
     (receita por categoria, marca, usuário e dia) quanto a análises de funil
     (`view` → `add_to_cart` → `purchase`) sem perder informação por pré-agregação.
  2. Permite decompor a variação de preço entre o preço praticado no evento
     (`valor_evento`, que varia ±10% em torno do catálogo) e o preço de tabela
     em `dim_produto`.
  3. Escala de forma previsível: na amostra representa 60 linhas; no dataset em
     escala representa 5.000.000 de linhas particionáveis por `sk_tempo`.

### Tabela fato complementar (constelação de fatos): `fato_avaliacao_produto`
- **Grão:** **1 linha por avaliação publicada (`review_id`)** para um produto,
  compartilhando a dimensão conformada `dim_produto`.
- **Por que incluí-la:** permite cruzar o desempenho comercial (receita e
  conversão da `fato_evento_marketplace`) com a percepção de qualidade dos
  clientes (`rating` de 1 a 5 e sentimento léxico `pos`/`neg`/`neu`) sem
  duplicar avaliações a cada evento de clique.

---

## 2. Diagrama do Esquema Estrela

```mermaid
erDiagram
    dim_tempo ||--o{ fato_evento_marketplace : "sk_tempo"
    dim_produto ||--o{ fato_evento_marketplace : "sk_produto"
    dim_usuario ||--o{ fato_evento_marketplace : "sk_usuario"
    dim_tipo_evento ||--o{ fato_evento_marketplace : "sk_tipo_evento"
    dim_produto ||--o{ fato_avaliacao_produto : "sk_produto"

    dim_tempo {
        INTEGER sk_tempo PK
        DATE data_completa
        INTEGER ano
        INTEGER trimestre
        INTEGER mes
        INTEGER dia
        INTEGER dia_semana
        INTEGER hora
    }

    dim_produto {
        INTEGER sk_produto PK
        BIGINT nk_product_id
        VARCHAR category
        VARCHAR brand
        VARCHAR title
        DECIMAL preco_catalogo
        BOOLEAN registro_atual
    }

    dim_usuario {
        INTEGER sk_usuario PK
        BIGINT nk_user_id
        INTEGER user_bucket
    }

    dim_tipo_evento {
        INTEGER sk_tipo_evento PK
        VARCHAR event_type
        INTEGER etapa_funil
        BOOLEAN gera_receita
    }

    fato_evento_marketplace {
        BIGINT sk_evento PK
        VARCHAR nk_event_id
        INTEGER sk_tempo FK
        INTEGER sk_produto FK
        INTEGER sk_usuario FK
        INTEGER sk_tipo_evento FK
        DECIMAL valor_evento
        DECIMAL valor_receita
        SMALLINT flag_view
        SMALLINT flag_add_to_cart
        SMALLINT flag_purchase
        BIGINT epoch_ts
    }

    fato_avaliacao_produto {
        BIGINT sk_avaliacao PK
        VARCHAR nk_review_id
        INTEGER sk_produto FK
        SMALLINT rating
        INTEGER qtd_tokens
        VARCHAR sentiment
    }
```

---

## 3. Tabelas, chaves e decisões de modelagem

| Tabela | Papel | Chave primária (*Surrogate Key*) | Chave natural (*Natural Key*) | Justificativa de desenho |
|---|---|---|---|---|
| **`dim_tempo`** | Dimensão conformada | `sk_tempo` (`INTEGER`, formato `YYYYMMDDHH` ou sequencial) | `data_completa` + `hora` | Evita funções de extração de data em tempo de consulta (`EXTRACT`), habilita *roll-up* por hora, dia, mês e trimestre. |
| **`dim_produto`** | Dimensão conformada (SCD Tipo 2) | `sk_produto` (`INTEGER`) | `nk_product_id` (`BIGINT`) | Desacopla o DW do ID operacional, mantém `category`, `brand`, `title` e `preco_catalogo` desnormalizados (evitando *joins* em cascata de *snowflake*) e permite rastrear histórico de alterações de preço via `valido_de`/`valido_ate`/`registro_atual`. |
| **`dim_usuario`** | Dimensão de cliente | `sk_usuario` (`INTEGER`) | `nk_user_id` (`BIGINT`) | Isola o identificador do usuário (`1000`–`1049`) e materializa `user_bucket` (`user_id % 10`) sem armazenar PII direta (aderente à LGPD). |
| **`dim_tipo_evento`** | Dimensão de domínio fechado | `sk_tipo_evento` (`INTEGER`) | `event_type` (`view`, `add_to_cart`, `purchase`) | Centraliza a ordem do funil (`etapa_funil`: 1, 2, 3) e a regra de negócio `gera_receita` (`TRUE` apenas para `purchase`). |
| **`fato_evento_marketplace`** | Tabela fato transacional | `sk_evento` (`BIGINT`) | `nk_event_id` (*degenerate dimension*) | Concentra as FKs inteiras para as 4 dimensões e as medidas numéricas; `nk_event_id` (`evt-...`) atua como dimensão degenerada para auditoria e rastreabilidade até a camada `silver`. |
| **`fato_avaliacao_produto`** | Tabela fato de qualidade | `sk_avaliacao` (`BIGINT`) | `nk_review_id` (*degenerate dimension*) | Permite análises de satisfação (`rating` médio e taxa de sentimento negativo) por categoria e marca via `dim_produto`. |

### Por que *Star Schema* em vez de *Snowflake*

Em um modelo *Snowflake*, `category` e `brand` seriam extraídas para tabelas
separadas (`dim_categoria`, `dim_marca`) ligadas a `dim_produto`. No contexto da
MercadoFacil, `category` (5 valores) e `brand` (5 valores) têm cardinalidade
baixíssima; mantê-las diretamente em `dim_produto` elimina dois *joins* extras
em todas as consultas analíticas e melhora o desempenho em motores colunares
(como Parquet/Athena e Redshift) com impacto desprezível de espaço.

---

## 4. Medidas definidas

| Medida | Tabela | Tipo de aditividade | Definição / regra de negócio |
|---|---|---|---|
| `valor_evento` | `fato_evento_marketplace` | Aditiva | Preço associado ao evento (`events.price`, em R\$). |
| `valor_receita` | `fato_evento_marketplace` | Aditiva | `valor_evento` quando `event_type = 'purchase'`, senão `0.00`. Permite somar receita diretamente (`SUM(valor_receita)`) sem filtro condicional repetitivo. |
| `flag_view`, `flag_add_to_cart`, `flag_purchase` | `fato_evento_marketplace` | Aditivas | Indicadores binários (`0` ou `1`) que permitem calcular contagens do funil em uma única passada (`SUM(flag_*)`). |
| `ticket_medio` | Calculada em consulta | Não aditiva (razão) | `SUM(valor_receita) / NULLIF(SUM(flag_purchase), 0)` — nunca deve ser somada entre categorias, sempre recalculada a partir das medidas aditivas. |
| `taxa_conversao_pct` | Calculada em consulta | Não aditiva (razão) | `SUM(flag_purchase) * 100.0 / NULLIF(SUM(flag_view), 0)`. |
| `participacao_receita_pct` | Calculada em consulta | Não aditiva (razão) | `SUM(valor_receita) * 100.0 / SUM(SUM(valor_receita)) OVER ()` (equivalente ao `pct_share` do estágio `viz`). |
| `rating`, `qtd_tokens` | `fato_avaliacao_produto` | Aditiva / Média | Nota numérica (`1`–`5`) e extensão da avaliação para monitoramento de satisfação por produto/categoria. |

---

## 5. Pergunta de negócio e consulta analítica

**Pergunta de negócio:**
> *"Quais são as 5 categorias de maior receita da MercadoFacil em um determinado ano, qual o volume de compras, o ticket médio, a taxa de conversão de visualização para compra (`view → purchase`) e a participação percentual (`pct_share`) de cada categoria na receita total?"*

A consulta SQL completa sobre o modelo dimensional está implementada no final de
[`docs/modelo-dimensional.sql`](modelo-dimensional.sql), utilizando CTE, `INNER JOIN`
com `dim_produto` e `dim_tempo` e funções de janela (`ROW_NUMBER() OVER` e
`SUM(...) OVER ()`) para retornar o ranking Top 5 e o `pct_share` em uma única
passada analítica.

