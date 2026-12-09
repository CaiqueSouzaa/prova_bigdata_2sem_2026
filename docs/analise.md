# Análise Crítica dos Resultados — Plataforma MercadoFacil

Este documento consolida os resultados obtidos sobre a **amostra local**
(`data/amostra/`, 60 eventos) e o **dataset em escala** (`aws-lab/data/escala/`,
5.000.000 eventos), avalia criticamente o modelo de Machine Learning frente a
uma linha de base justificada, explica o problema de vazamento de dados
(`event_type_idx`) e analisa o comportamento e as limitações da abordagem de
análise de sentimento por léxico.

---

## 1. Resultados consolidados: amostra local vs. dataset em escala

| Indicador | Amostra local (`seed=42`) | Dataset em escala (`seed=42`, 5M) | Observação analítica |
|---|---:|---:|---|
| Eventos totais | 60 | 5.000.000 | Escala 83.333× maior |
| `view` / `add_to_cart` / `purchase` | 40 (66,7%) / 14 (23,3%) / 6 (10,0%) | 3.002.011 (60,04%) / 1.497.651 (29,95%) / 500.338 (10,01%) | Convergência exata para os pesos nominais do funil (60% / 30% / 10%) |
| Produtos no catálogo | 10 (3 categorias presentes) | 250.000 (5 categorias ~50k cada) | Na amostra faltam `casa` e `esporte` por variância amostral |
| Usuários compradores | 6 (de 39 ativos na amostra) | 50 (100% da faixa `1000..1049`) | Faixa fixa `USER_SPAN = 50` satura rapidamente em escala |
| Receita total consolidada | R\$ 1.816,26 | R\$ 127.579.287,65 | Ticket médio em escala: ~R\$ 254,99 (coerente com preço médio de catálogo R\$ 254,87) |
| Categoria líder em receita | `livros` (R\$ 885,52; 48,76%) | `casa` (R\$ 25.766.547,13; 20,20%) | Decidir estoque/marketing pela amostra levaria a erro estratégico grave |
| Acurácia `DecisionTreeClassifier` | **0,9444** (17/18) | **0,8112** (1.216.729 / 1.500.000) | Na escala fica **8,88 p.p. abaixo** da linha de base majoritária (0,9000) |
| Distribuição NLP (`neg` / `neu` / `pos`) | 10 (66,7%) / 3 (20,0%) / 2 (13,3%) | 416.584 (33,33%) / 416.760 (33,34%) / 416.656 (33,33%) | Converge para equilíbrio 1/3 – 1/3 – 1/3 em 1.250.000 reviews |

### Receita por categoria em escala (Amazon Athena — `mercadofacil_gold_db.receita_por_categoria`)

| Rank | Categoria | Receita (R\$) | Participação (`pct_share`) | Compras | Ticket médio (R\$) |
|:---:|---|---:|---:|---:|---:|
| 1 | `casa` | 25.766.547,13 | 20,20% | 100.951 | 255,24 |
| 2 | `eletronicos` | 25.745.953,17 | 20,18% | 100.496 | 256,19 |
| 3 | `moda` | 25.674.345,26 | 20,12% | 100.446 | 255,60 |
| 4 | `livros` | 25.315.759,77 | 19,84% | 99.347 | 254,82 |
| 5 | `esporte` | 25.076.682,32 | 19,66% | 99.098 | 253,05 |

---

## 2. Por que `event_type_idx` **não pode** ser usada como feature no estágio `ml`

A coluna `event_type_idx` em `features.parquet` codifica diretamente o tipo do
evento: `0 = view`, `1 = add_to_cart`, `2 = purchase`. Já a variável-alvo
`converteu` é definida exatamente por:

$$\text{converteu} = \mathbb{I}(\text{event\_type} = \text{"purchase"}) \iff \text{event\_type\_idx} = 2$$

Incluir `event_type_idx` no conjunto de features configura um caso clássico de
**vazamento de dados (*data leakage* / *target leakage*)**:

1. **Relação determinística com o rótulo:** a árvore de decisão encontra uma
   única regra trivial (`se event_type_idx > 1.5 → converteu = 1`), alcançando
   **100% de acurácia artificial** sem aprender absolutamente nada sobre o
   comportamento de compra.
2. **Indisponibilidade no momento da inferência:** em produção, o objetivo do
   modelo é prever *antes* do desfecho se um usuário vai converter; no instante
   em que já sabemos que o evento é `purchase` (`event_type_idx == 2`), a
   conversão já aconteceu e a predição não tem utilidade alguma.

Por isso, `src/stages/ml.py` fixa explicitamente a lista
`FEATURES_ORDENADAS = ("price", "price_ratio", "user_bucket")` e os testes
automatizados garantem que `event_type_idx` nunca entre no treino.

---

## 3. Avaliação crítica do modelo de Machine Learning

### Escolha e justificativa da linha de base (*baseline*)

Como a variável-alvo `converteu` é fortemente **desbalanceada** (~90% classe `0`
e ~10% classe `1`), a linha de base mais honesta e obrigatória é o **classificador
majoritário (*DummyClassifier — most_frequent*)**, que prevê `0` (não converteu)
para todos os eventos. Qualquer modelo de classificação útil precisa superar essa
linha de base não apenas em acurácia global, mas principalmente em capacidade de
detectar a classe minoritária positiva (`precision`, `recall` e `F1` da classe `1`).

### Comparativo empírico: Amostra vs. Escala (5.000.000 de eventos)

| Métrica (conjunto de teste 30%) | Amostra (`n_test = 18`, 2 positivos) | Escala 5M (`n_test = 1.500.000`, 149.927 positivos) |
|---|---:|---:|
| **Linha de base majoritária (sempre `0`)** | **0,8889** (16/18) | **0,9000** (1.350.073 / 1.500.000) |
| **Acurácia do `DecisionTreeClassifier`** | **0,9444** (17/18) | **0,8112** (1.216.729 / 1.500.000) |
| Diferença sobre a linha de base | +5,55 p.p. *(ilusão de amostra pequena)* | **-8,88 p.p. (pior que o baseline!)** |
| Matriz de confusão `[[TN, FP], [FN, TP]]` | `[[16, 0], [1, 1]]` | `[[1.200.281, 149.792], [133.479, 16.448]]` |
| *Precision* (classe `1` — `purchase`) | 1,0000 | **0,0989** (~10%, igual ao acaso) |
| *Recall* (classe `1` — `purchase`) | 0,5000 (1 de 2) | **0,1097** |
| *F1-score* (classe `1` — `purchase`) | 0,6667 | **0,1040** |

### Diagnóstico crítico

1. **A acurácia de `0,9444` na amostra é enganosa:** com apenas **2 compras** no
   conjunto de teste (18 registros), acertar uma única compra eleva a acurácia em
   +5,55 p.p. por pura flutuação estatística.
2. **O teste em escala (1,5 milhão de linhas) expõe ausência de sinal e *overfitting*:**
   - As três features disponíveis (`price`, `price_ratio`, `user_bucket`) são
     estatisticamente **independentes** do sorteio de `event_type`, logo não
     contêm poder preditivo real para conversão.
   - Sem limite de profundidade (`max_depth=None`), a `DecisionTreeClassifier`
     cresce até memorizar os 3,5 milhões de exemplos de treino, particionando o
     espaço de ruído em folhas que preveem classe `1` em ~11% dos casos. No
     teste, isso produz acurácia esperada de `0,90 × 0,89 + 0,10 × 0,11 ≈ 0,812`
     (medido: **0,8112**) — substancialmente **pior que o baseline de 0,9000**,
     com *precision* de `9,89%` (equivalente a sortear aleatoriamente!).
3. **O que seria necessário para um modelo real de conversão:**
   - *Feature engineering* comportamental anterior ao evento (número de `view` e
     `add_to_cart` recentes do usuário na sessão, tempo desde o último clique,
     afinidade histórica do usuário com a categoria/marca, desconto real frente
     à concorrência);
   - Divisão temporal (*time-based split*) em vez de `shuffle=True`, evitando
     misturar passado e futuro;
   - Regularização (`max_depth`, `min_samples_leaf`), modelos de *gradient boosting*
     (LightGBM/XGBoost ou Spark MLlib GBTClassifier) e avaliação por **PR-AUC**,
     **F1** e **calibração de probabilidades** (em vez de acurácia bruta).

---

## 4. Relação entre sentimento calculado e `rating`, limitações e melhorias

### Cruzamento sentimento × `rating`

| Sentimento (`nlp`) | Amostra (`n = 15`) | Escala (`n = 1.250.000`) | Faixa de `rating` observada |
|---|---:|---:|---|
| **`neg`** | 10 (`rating 1`: 5; `rating 2`: 5) | 416.584 (`rating 1`: 207.701; `rating 2`: 208.883) | **100% em `rating ∈ {1, 2}`** |
| **`neu`** | 3 (`rating 3`: 3) | 416.760 (`rating 3`: 416.760) | **100% em `rating = 3`** |
| **`pos`** | 2 (`rating 4`: 2; `rating 5`: 0) | 416.656 (`rating 4`: 208.363; `rating 5`: 208.293) | **100% em `rating ∈ {4, 5}`** |

Na base gerada, a concordância entre o sentimento léxico e a faixa de `rating`
é de **100%** tanto na amostra quanto nos 1,25 milhão de reviews em escala. Isso
ocorre porque o vocabulário de `reviews.jsonl` é controlado (9 frases fixas — 3
positivas, 3 negativas e 3 neutras — pareadas respectivamente às faixas 4–5, 1–2
e 3). Contudo, inspecionar os textos revela uma fragilidade importante já visível
nos próprios dados.

### Limitações da abordagem léxica atual

1. **Cegueira para escopo de negação (*bag-of-words*):** na frase real do dataset
   `"pessimo quebrou rapido nao recomendo"`, o léxico soma 1 positivo (`recomendo`)
   e 3 negativos (`pessimo`, `quebrou`, `nao`), classificando corretamente como
   `neg` **apenas porque há outras duas palavras negativas**. Se um cliente
   escrevesse simplesmente `"nao recomendo"` ou `"nao gostei"`, haveria empate
   (1 negativo vs. 1 positivo) e o classificador rotularia erroneamente como
   **`neu`** (comprovado no teste unitário `test_nlp_classificar_texto_regras_e_empate`).
2. **Dependência de grafia exata (sem pontuação, acentuação ou lematização):**
   separar apenas por espaço em branco faz com que `"excelente!"`, `"ótima"` (com
   acento agudo), `"péssimo"`, `"quebrada"` ou `"recomendaram"` não casem com o
   léxico fixo (`excelente`, `otima`, `pessimo`, `quebrou`, `recomendo`).
3. **Ausência de pesos, intensidade e sarcasmo:** todos os termos valem igualmente
   `+1` ou `-1` (não diferencia `"bom"` de `"excelente"` nem detecta ironia como
   `"parabens pela entrega que demorou dois meses"`).
4. **Incapacidade de extrair aspectos (*Aspect-Based Sentiment*):** uma avaliação
   como `"produto excelente, mas entrega pessima"` empataria em `neu`, escondendo
   que o produto é elogiado e o gargalo está na logística.

### O que melhoraríamos em produção

1. **Pré-processamento linguístico em português:** remoção de pontuação,
   normalização Unicode/acentos (NFKD), lematização/stemming e tratamento de
   bigramas de negação (`nao_recomendo`, `nao_funcionou`).
2. **Modelos supervisionados ou contextuais:** treinar um classificador
   supervisionado (TF-IDF com n-gramas 1–2 + Regressão Logística/LinearSVC usando
   `rating` histórico como rótulo) ou aplicar um modelo Transformer pré-treinado
   em português (ex.: **BERTimbau** / **Spark NLP** em cluster Spark para escalar
   aos 1,25M+ reviews), medindo Macro-F1 e matriz de confusão contra notas reais.
3. **Análise de sentimento por aspecto (ABSA):** separar sentimento sobre
   *produto*, *preço*, *atendimento* e *entrega*, gerando alertas direcionados
   para as áreas responsáveis na MercadoFacil.

