# Visualização de Dados e Storytelling — MercadoFacil

Seguindo os princípios de visualização em larga escala (agregação prévia para
evitar *overplotting*, clareza visual e *storytelling* orientado à decisão),
apresentamos abaixo **três gráficos** construídos a partir dos resultados reais
do pipeline local (`data/amostra/`) e do Data Lake na AWS (`5.000.000` de
eventos).

---

## Gráfico 1 — Receita e Participação Percentual por Categoria (Amostra vs. Escala)

![Receita e participação percentual por categoria: amostra vs. escala](img/grafico_01_receita_categorias.png)

- **Pergunta de negócio:** *Quais categorias concentram a receita da MercadoFacil e como essa distribuição muda quando passamos da amostra local (60 eventos) para o volume em escala (5.000.000 de eventos)?*
- **Frase de leitura:** Enquanto na amostra local (`R$ 1.816,26` em 6 compras) a categoria `livros` aparenta concentrar 48,76% da receita e `casa`/`esporte` ficam zeradas, em escala (`R$ 127.579.287,65` em 500.338 compras) todas as cinco categorias se equilibram em torno de ~20% cada, com `casa` liderando por margem estreita (20,20%, R\$ 25,77M) sobre `eletronicos` (20,18%, R\$ 25,75M).
- **Justificativa do tipo de gráfico:** o **gráfico de barras horizontais ordenadas em dois painéis lado a lado** é superior a gráficos de pizza ou setores para comparar magnitudes muito próximas (como 20,20% vs. 20,18% vs. 20,12% na escala), pois o olho humano compara comprimentos em uma linha base comum com muito maior precisão do que ângulos; além disso, rótulos horizontais permitem ler nomes de categorias e valores (`R$` + `pct_share`) sem rotação ou sobreposição.

---

## Gráfico 2 — Relação entre Sentimento Léxico e Nota (`rating` 1 a 5)

![Relação entre sentimento léxico e rating](img/grafico_02_sentimento_vs_rating.png)

- **Pergunta de negócio:** *O sentimento calculado pelo léxico (`neg`, `neu`, `pos`) acompanha a nota numérica (`rating` de 1 a 5) dada pelos clientes nas 1.250.000 avaliações em escala, e a amostra de 15 reviews representa bem essa distribuição?*
- **Frase de leitura:** Em escala (1.250.000 avaliações), há alinhamento de 100% entre sentimento e faixa de nota — notas 1 e 2 são 100% negativas (416.584; 33,33%), nota 3 concentra sozinha todo o terço neutro (416.760; 33,34%) e notas 4 e 5 são 100% positivas (416.656; 33,33%) —, contrastando com o forte viés negativo da amostra pequena (66,7% `neg` em apenas 15 reviews).
- **Justificativa do tipo de gráfico:** o **gráfico de colunas verticais ordenadas pela escala ordinal de `rating` (1 → 5) com codificação semântica de cor** (vermelho = negativo, cinza = neutro, verde = positivo) evidencia imediatamente tanto a correspondência por faixa quanto o pico no `rating 3` (que recebe o dobro de avaliações de cada nota extrema isolada); o painel lateral com **barras 100% empilhadas** facilita a comparação proporcional direta entre amostra (n = 15) e escala (n = 1.250.000) sem distorção de escala absoluta.

---

## Gráfico 3 — Impacto da Organização Física no Amazon Athena (5M Eventos)

![Impacto da organização física no Amazon Athena](img/grafico_03_benchmark_athena.png)

- **Pergunta de negócio:** *Quanto de volume escaneado (custo direto) e tempo de consulta o particionamento físico por `(event_type, category)` economiza no Amazon Athena sobre a tabela de 5 milhões de eventos?*
- **Frase de leitura:** Para exatamente a mesma consulta filtrada (`WHERE event_type = 'purchase' AND category = 'eletronicos'`, retornando 100.496 compras e R\$ 25.745.953,17), particionar a tabela em Parquet por `(event_type, category)` reduziu o volume escaneado de **25,93 MB** para **0,46 MB (471,5 KB)** — uma economia de **98,22% (56,3× menos I/O)** — e acelerou a execução na engine do Athena em **28,2%** (de 1.014 ms para 728 ms).
- **Justificativa do tipo de gráfico:** **dois gráficos de barras verticais pareados com eixos independentes (MB e ms)** isolam duas grandezas de unidades diferentes sem recorrer a eixos duplos enganosos, deixando o contraste visual de 56,3× em volume escaneado imediatamente perceptível para públicos técnicos e executivos.

