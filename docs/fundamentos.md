# Fundamentos de Big Data — MercadoFacil

Este documento analisa o cenário da **MercadoFacil** sob a ótica dos
fundamentos de Big Data: os **5 Vs** sustentados por medições reais dos dados
gerados, a estratégia de **escalabilidade** e seus *trade-offs*, os **riscos
éticos e de privacidade** sob a LGPD e o dimensionamento em **HDFS** para o
dataset em escala.

---

## 1. Por que o problema da MercadoFacil é Big Data (os 5 Vs com números reais)

Para caracterizar o problema, adotamos o modelo dos **5 Vs** (*Volume,
Velocidade, Variedade, Veracidade e Valor*), pois ele captura simultaneamente os
desafios de infraestrutura (armazenamento e processamento distribuído) e de
negócio (qualidade e monetização dos insights) presentes em um marketplace de
e-commerce.

| V do Big Data | Métrica escolhida | Evidência real na Amostra (`data/amostra/`) | Evidência real em Escala (`aws-lab/data/escala/`, 5M) | Por que exige arquitetura de Big Data |
|---|---|---|---|---|
| **Volume** | Contagem de registros e tamanho em disco por camada | 60 eventos (`7.790 B` JSONL), 10 produtos (`1.488 B` JSON), 15 reviews (`1.787 B` JSONL); total dos 7 arquivos: **27.145 B (~26,5 KiB)**. | **5.000.000 eventos** (`653.947.457 B` = 623,7 MiB JSONL), **250.000 produtos** (`35,26 MB` JSON), **1.250.000 reviews** (`150,44 MB` JSONL); total `raw/`: **984.256.527 B (938,7 MiB)**. No cenário alvo de produção (1 TB por base), atinge **4 TB brutos (~5,84 TB somando camadas)**. | Cresce linearmente com o tráfego; planilhas e bancos relacionais em nó único saturam memória e I/O em *joins* e deduplicações na casa de milhões/bilhões de linhas. |
| **Velocidade** | Cadência de chegada de eventos e latência de consumo | 60 eventos distribuídos em 1 hora (`ts` de `1704067200` a `1704070740`, passo de 60 s); consumidos em 3 micro-batches no Spark Structured Streaming (`stream`). | 5.000.000 eventos em sequência contínua (`ts` de `1704067200` a `2004067140`); ingestão em lote processada no AWS Glue 4.0 em **256 s** (~19.531 eventos/s de vazão média) e consultas analíticas no Athena em **528 ms – 1.014 ms**. | Ações de precificação, detecção de abandono de carrinho e monitoramento do funil perdem eficácia se dependerem de cargas lentas em nó único; exigem streaming em micro-batches (Kafka + Spark Streaming) e consultas de sub-segundo sobre a Gold. |
| **Variedade** | Quantidade de formatos e níveis de estruturação | 4 formatos distintos no mesmo domínio: **estruturado colunar** (`events.parquet`, `products.parquet`, `features.parquet`), **semiestruturado** (`events.jsonl`, `products.json`, `reviews.jsonl`) e **não estruturado textual** (`titles.txt` e campo livre `reviews.text`). | Mesmos 4 formatos heterogêneos escalados para 938,7 MiB: 623,7 MiB de JSONL de eventos, 33,6 MiB de array JSON de catálogo, 143,5 MiB de texto livre em reviews (média de **5,67 tokens/review**) e 133,0 MiB em Parquet. | Um único motor ou schema rígido não resolve todos os formatos: exige Data Lake (*schema-on-read* na `raw`), NoSQL documental para catálogo, NLP para texto livre e Data Warehouse/Parquet (*schema-on-write* na `silver`/`gold`). |
| **Veracidade** | Taxa de integridade, domínio fechado e desvios potenciais | 60/60 eventos válidos, mas com forte variação de preço (±10% sobre catálogo) e desbalanceamento de 90%/10% em `converteu`; na amostra de 15 reviews, 66,7% são negativas (viés de amostra pequena). | Em 5M eventos, a distribuição converge para 60,04% `view` (`3.002.011`), 29,95% `add_to_cart` (`1.497.651`) e 10,01% `purchase` (`500.338`). Sem validação na `silver/`, registros com `event_type` inválido, preço `<= 0` ou `event_id` duplicado distorcem receita e ML — por isso aplicamos 14 regras de validação com desvio auditável para `quarentena/`. | Em grandes volumes, erros raros (0,1% de 5M = 5.000 linhas corrompidas) se tornam relevantes financeiramente; a veracidade exige validação automatizada e quarentena rastreável. |
| **Valor** | Receita consolidada, eficiência do funil e redução de custo | Receita total de **R\$ 1.816,26** em 6 compras (`livros` liderando com 48,76%), exposta instantaneamente via API HTTP local (`< 0,2 s` de startup). | **R\$ 127.579.287,65** em receita consolidada (`500.338` compras, ticket médio ~R\$ 254,99), identificação das combinações categoria × marca líderes (ex.: `eletronicos / umbrella` com **R\$ 5.215.276,73** e conversão de 16,81%) e redução de **98,22%** nos bytes escaneados no Athena com particionamento físico (`25,93 MB` → `471,52 KB`). | Dados brutos não geram retorno sozinhos: o valor emerge ao transformar 938,7 MiB de logs em KPIs acionáveis de receita, funil, qualidade de produtos e economia direta em nuvem. |

---

## 2. Estratégia de escalabilidade e *trade-offs*

### Estratégia adotada
Adotamos **escalabilidade horizontal (*scale-out*) com arquitetura *serverless* desacoplada entre armazenamento e computação**:

1. **Armazenamento elástico separado (Amazon S3 / HDFS):** o crescimento de volume (de 938,7 MiB para 4 TB+) não exige redimensionar servidores nem migrar discos; basta gravar novas partições em formato colunar (Parquet Snappy, que reduziu o volume em **82,3%** na transição `raw` → `silver`).
2. **Computação elástica sob demanda (Apache Spark no AWS Glue 4.0 + Amazon Athena):** o paralelismo escala horizontalmente adicionando *workers* (`2 × G.1X` para 5M eventos; `20 × G.2X` com *Auto Scaling* para 1 TB/base) e zera o custo entre execuções, sem manter clusters ociosos 24/7.
3. **Camada de servimento leve e replicável (`api`):** a API de consulta local lê apenas os agregados pré-calculados da camada analítica (sem estado em disco), permitindo escalar horizontalmente por múltiplas réplicas atrás de um *load balancer* se o tráfego de leitura crescer.

### Por que *scale-out* em vez de *scale-up* (escalabilidade vertical)
A escalabilidade vertical (trocar por uma única máquina com mais CPU/RAM) possui teto físico e custo exponencial, além de manter um **ponto único de falha**. No cenário alvo da MercadoFacil (4 TB brutos em 4 bases), uma máquina única sofreria gargalo de I/O de disco e RAM durante *joins* e deduplicações, enquanto o processamento distribuído em Spark particiona os dados em paralelo com tolerância a falhas via grafo de linhagem (RDD/DataFrame).

### *Trade-offs* da escolha

| Ganho (*scale-out* + *serverless*) | Custo / *trade-off* assumido | Como mitigamos no projeto |
|---|---|---|
| Elasticidade virtualmente ilimitada e pagamento por uso | **Sobrecarga de inicialização (*cold start*):** JVM + cluster Spark levam ~3–8 s (no Glue 4.0: 8 s de startup), tornando micro-volumes (< 1 MB) desproporcionalmente lentos. | Usamos Python leve sem Spark nos estágios pós-agregados (`dw`, `viz`, `api`) e compartilhamos uma única `SparkSession` no estágio `pipeline`. |
| Paralelismo distribuído sobre terabytes | **Custo de *shuffle* em rede e risco de *small files*:** partições mal dimensionadas degradam Glue Crawler e Athena. | Controlamos `repartition(4)` na `silver` e `repartition("event_type", "category")` na `gold`, mantendo 15 partições equilibradas (2,2–12,3 MiB). |
| Desacoplamento armazenamento/computação no S3 | **Consistência transacional limitada em Parquet puro** (operações `UPDATE`/`DELETE` por usuário exigem reescrever partições). | Para produção com exclusões LGPD e *upserts* contínuos, evoluiríamos `silver/` e `gold/` para tabelas **Apache Iceberg**. |

---

## 3. Riscos éticos e de privacidade (LGPD)

### Dados que exigem cuidado e base legal

Embora a base atual não contenha nome, CPF ou e-mail explícitos, ela ainda apresenta riscos reais regulados pela **Lei Geral de Proteção de Dados Pessoais — LGPD (Lei nº 13.709/2018)**:

1. **`user_id` combinado ao histórico de navegação e compra (`events`, `features`):** sob o **art. 5º, I e art. 13, § 4º da LGPD**, um identificador persistente (`user_id`) vinculado a horários (`ts`), produtos vistos e valores gastos constitui **dado pessoal pseudonimizado** — basta cruzar com a tabela transacional de cadastro da MercadoFacil (ou com padrões temporais raros) para reidentificar a pessoa natural.
2. **Texto livre das avaliações (`reviews.jsonl` → campo `text`):** em produção, clientes frequentemente escrevem nomes próprios, telefones, endereços de entrega ou números de pedido no texto da avaliação, gerando exposição acidental de **PII não estruturada** no Data Lake.
3. **Decisões automatizadas em Machine Learning (`ml` — conversão e precificação dinâmica):** o **art. 20 da LGPD** garante ao titular o direito de revisão de decisões tomadas unicamente com base em tratamento automatizado. Usar atributos indiretos (como `user_bucket`, localização ou histórico de preços) para precificação discriminatória ou restrição de crédito/ofertas configura risco ético e regulatório.

### Medidas técnicas e de governança adotadas e recomendadas

- **Minimização de dados (LGPD, art. 6º, III):** a dimensão `dim_usuario` e as tabelas `gold` não armazenam PII direta (nome, CPF, e-mail, IP); os KPIs executivos (`receita_por_categoria`, `funil_por_categoria_marca`) são estritamente agregados, inviabilizando identificação individual.
- **Segurança e menor privilégio (LGPD, art. 46):** bucket S3 privado com `BlockPublicAccess` integral, criptografia em repouso **SSE-S3 (AES-256)** e política **IAM de menor privilégio** (documentada em `aws-lab/nuvem.md`, restringindo `raw/` a somente leitura para o ETL e isolando logs).
- **Higienização de texto livre (produção):** aplicar detecção e mascaramento automático de PII (regex/NER para CPF, e-mail, telefone) na transição `raw/` → `silver/` antes de liberar `reviews` para NLP.
- **Retenção e direito de eliminação (LGPD, art. 18, VI):** adotar políticas de ciclo de vida (*S3 Lifecycle*) para expirar dados brutos após o prazo legal e formatos transacionais (Apache Iceberg) que viabilizem remoção pontual por `user_id` mediante solicitação do titular.
- **Auditoria de modelos de ML:** monitorar vazamento de dados (*data leakage*, como a exclusão obrigatória de `event_type_idx`), documentar limitações em `docs/analise.md` e auditar vieses por segmento antes de qualquer uso em produção.

---

## 4. HDFS — Cálculo de blocos e espaço bruto do `events.jsonl` em escala

### Dados de entrada (medidos no dataset em escala com `seed=42`, 5.000.000 de eventos)

- Tamanho exato do arquivo `aws-lab/data/escala/events.jsonl`: **`653.947.457 bytes`** (`623,65 MiB` em base binária / `653,95 MB` em base decimal).
- Parâmetros do HDFS:
  - Tamanho de bloco padrão (`dfs.blocksize`): **128 MB** (`128 MiB = 128 × 1.048.576 = 134.217.728 bytes`, padrão interno do Hadoop/HDFS; também apresentamos o valor em base decimal `128.000.000 bytes` para comparação).
  - Fator de replicação (`dfs.replication`): **3**.

### Conta passo a passo

#### 1) Convenção binária do HDFS (`128 MiB = 134.217.728 bytes`) — padrão do `dfs.blocksize`

1. **Número de blocos lógicos:**
   $$\text{Blocos lógicos} = \left\lceil \frac{653.947.457}{134.217.728} \right\rceil = \lceil 4{,}872288\dots \rceil = \mathbf{5\text{ blocos}}$$
   - 4 blocos cheios de `134.217.728 bytes` (`128,00 MiB` cada) = `536.870.912 bytes`;
   - 1 bloco final parcial de `653.947.457 - 536.870.912 = 117.076.545 bytes` (`111,65 MiB`).

2. **Número total de blocos físicos armazenados nos DataNodes (com replicação 3):**
   $$\text{Blocos físicos} = 5 \times 3 = \mathbf{15\text{ réplicas de bloco}}$$

3. **Espaço bruto real ocupado no cluster HDFS:**
   > Importante: no HDFS, o último bloco ocupa no sistema de arquivos do DataNode **apenas o tamanho real dos dados gravados** (`111,65 MiB`), e **não** um bloco cheio de `128 MiB`.

   $$\text{Espaço bruto} = 653.947.457 \times 3 = \mathbf{1.961.842.371\text{ bytes}} \approx \mathbf{1{,}83\text{ GiB}} \quad (\text{ou }\mathbf{1{,}96\text{ GB}}\text{ decimais})$$

*(Observação em base decimal: caso se utilize `128 MB = 128.000.000 bytes`, o quociente é `653.947.457 / 128.000.000 = 5,10896` → **6 blocos lógicos** e **18 blocos físicos** com replicação 3, mas o espaço bruto total permanece exatamente **`1.961.842.371 bytes` ≈ `1,96 GB`**, pois o 6º bloco parcial armazena apenas `13.947.457 bytes` × 3.)*

### O que cada parâmetro garante no HDFS

- **Tamanho de bloco de 128 MB (`dfs.blocksize`):**
  1. **Minimiza o custo de *seek* em disco e maximiza leitura sequencial:** o tempo de transferência sequencial de 128 MB domina completamente o tempo de posicionamento mecânico/latência de rede, otimizando varreduras analíticas completas (*batch*).
  2. **Reduz pressão de memória no NameNode:** o NameNode mantém todos os metadados de blocos em RAM (~150 bytes por bloco); blocos grandes evitam milhões de entradas minúsculas (o clássico *small files problem*).
  3. **Define a unidade padrão de paralelismo:** cada bloco corresponde normalmente a 1 *Input Split* (1 tarefa *Map* no MapReduce ou 1 partição inicial no Spark), permitindo distribuir a leitura do `events.jsonl` em paralelo por 5 tarefas simultâneas.

- **Fator de replicação 3 (`dfs.replication`):**
  1. **Tolerância a falhas de hardware e rack (*Rack Awareness*):** o HDFS grava a 1ª réplica no nó local, a 2ª em outro rack e a 3ª em outro nó do 2º rack; assim o cluster suporta a queda simultânea de **até 2 DataNodes** (ou de um rack inteiro) sem perda de dados nem interrupção de leitura.
  2. **Alta disponibilidade e *Data Locality*:** ter 3 cópias em nós distintos aumenta a probabilidade de o agendador (YARN) executar tarefas MapReduce/Spark diretamente no nó que já possui o bloco localmente, reduzindo tráfego de rede no cluster.
  3. **Integridade contínua:** o HDFS valida *checksums* periodicamente; se uma réplica sofrer corrupção silenciosa em disco, ela é descartada e reconstruída automaticamente a partir das outras duas réplicas íntegras.

