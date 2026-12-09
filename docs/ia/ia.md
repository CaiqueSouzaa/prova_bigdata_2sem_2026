## 1. Ferramenta utilizada e método de trabalho

O trabalho contou com o apoio de um **assistente baseado em LLM**, usado como
**tutor e consultor técnico**: tirar dúvidas, explicar conceitos, sugerir
abordagens e revisar decisões. **Todo o código, a infraestrutura e a
documentação foram escritos pelo autor**, que também executou e validou cada
entrega.

O trabalho seguiu a sequência: planejamento → ambiente Docker → implementação
dos 11 estágios em blocos → nuvem AWS Learner Lab → documentação analítica. As
validações foram feitas por execução real em container Docker offline
(`--network none`) e na conta AWS Academy Learner Lab (`us-east-1`).

---

## 2. Interações com a IA e validação de cada entrega

### Sessão 1 — Planejamento e arquitetura (08/12/2026)

> **[16:12]** O enunciado pede um planejamento com 7 seções
> obrigatórias. Como posso organizar esse documento para que fique claro e
> fácil de avaliar?
>
> **IA:** Uma boa prática é seguir a mesma ordem das seções do enunciado, usando
> um título para cada uma, para que o avaliador encontre tudo rapidamente. Em
> cada seção, apoie as afirmações em números reais dos seus dados, em vez de
> estimativas.
>
> **[16:31]** E para o diagrama de arquitetura, qual formato você
> recomenda?
>
> **IA:** Um formato vetorial como SVG é bom para editar e mantém a qualidade em
> qualquer tamanho. Vale exportar também um PNG, porque ele abre em qualquer
> visualizador e no próprio repositório.
>
> **[16:54]** Escrevi o `docs/planejamento.md` e desenhei o
> `docs/img/arquitetura.svg`, exportando também o `.png`. Conferi as 7 seções e
> chequei os números diretamente em `data/amostra/`.
>
> **[17:01]** Revisando o arquivo, notei títulos com níveis
> inconsistentes e alguns erros de digitação. Tem alguma forma prática de
> revisar isso?
>
> **IA:** Confira se a hierarquia de títulos segue uma ordem lógica (`#`, `##`,
> `###`, sem pular níveis) e se listas e tabelas usam o mesmo padrão em todo o
> documento. Para os erros de texto, uma releitura em voz alta ou um corretor
> ortográfico ajudam a encontrar o que passa despercebido.
>
> **[17:03]** Corrigi a formatação e os erros de texto.

**Validação (pelo autor):** conferência das 7 seções obrigatórias, inspeção
visual do diagrama PNG e checagem dos números contra `data/amostra/`.

**Commits:** (17:00:28) — planejamento e diagrama;
(17:03:57) — correções de formatação e texto.

---

### Sessão 2 — Ambiente e CLI (08/12/2026)

> **[17:22]** Quero que o projeto rode inteiro offline dentro do
> Docker. Como garanto que ele não depende de internet na execução?
>
> **IA:** Instale todas as dependências durante o build e pine as versões no
> `requirements.txt`, para que o ambiente seja reprodutível. Depois, teste o
> container com `--network none`: se algo tentar baixar pacotes ou dados em
> tempo de execução, vai falhar e você descobre na hora.
>
> **[17:48]** Faz sentido usar um `.dockerignore`?
>
> **IA:** Sim. Ele evita copiar para a imagem arquivos desnecessários, como
> caches, ambientes virtuais e dados grandes, o que deixa o build mais rápido e
> a imagem menor.
>
> **[18:06]** E como estruturo uma CLI única para disparar os
> estágios?
>
> **IA:** Um caminho comum é ter um ponto de entrada (por exemplo, um `cli.py`)
> que recebe o nome do estágio como argumento e chama o módulo correspondente.
> Funções de leitura e escrita de arquivos podem ficar num módulo utilitário
> separado. Teste também o script chamado de outro diretório, para garantir que
> os caminhos não dependem de onde ele é executado.
>
> **[18:37]** Escrevi o `Dockerfile`, o `.dockerignore`, o `run.sh`, o
> `src/cli.py` e o `src/io_utils.py`. Rodei o `docker build` e executei o
> container com `--network none`, confirmando Python 3.10.22, JDK 17.0.21, os
> pacotes pinados, o `pytest` e o `/app/run.sh` chamado a partir de `/tmp`.

**Validação (pelo autor):** build sem alterações e execução offline
verificando versões, dependências, `pytest` e o `run.sh` fora do diretório da
aplicação.

**Commit:** (18:41:00) — Dockerfile, `run.sh` e estrutura base da
CLI.

---

### Sessão 3 — Parte A (11 estágios, em três blocos) (08/12/2026)

#### Bloco 1 — `wordcount`, `stream` e `nosql`

> **[18:58]** São 11 estágios na Parte A. Como organizo o código para
> não virar um arquivo gigante?
>
> **IA:** Separe cada estágio em seu próprio módulo, com uma função de entrada
> padronizada. Assim cada um pode ser testado isoladamente e a CLI só precisa
> saber qual módulo chamar. Implementar em blocos, testando cada um antes de
> seguir, também facilita encontrar erros.
>
> **[19:24]** Ouvi falar de teste de propriedade. Quando faz sentido
> usar?
>
> **IA:** É útil quando existe uma regra que deve valer para qualquer entrada.
> Um exemplo clássico é o *round-trip*: se você grava um dado e depois o lê de
> volta, o resultado tem que ser igual ao original. A biblioteca `hypothesis`
> gera muitas entradas aleatórias para verificar essa regra.
>
> **[20:12]** Implementei `wordcount`, `stream` e `nosql` com seus
> testes, incluindo o *round-trip* com `hypothesis`, e registrei as decisões de
> cada estágio. Os testes passaram no container offline.

**Commit:** (20:18:24) — estágios `wordcount`, `stream` e `nosql`.

#### Bloco 2 — `rdd`, `sql`, `ml` e `nlp`

> **[20:35]** Qual a diferença prática entre trabalhar com RDD e com
> Spark SQL?
>
> **IA:** O RDD é a API de mais baixo nível: você controla cada transformação,
> mas o Spark otimiza menos. Com Spark SQL e DataFrames, você descreve o
> resultado desejado e o otimizador escolhe o plano de execução. Comparar as
> duas abordagens sobre o mesmo dado ajuda a justificar as decisões.
>
> **[21:02]** Nos estágios de ML e NLP, como escolho as métricas para
> avaliar os modelos?
>
> **IA:** Depende da tarefa. Em classificação, acurácia sozinha engana quando as
> classes são desbalanceadas, então vale olhar também precisão, revocação e F1.
> Separe sempre dados de treino e teste, para que a métrica reflita dados que o
> modelo não viu.
>
> **[21:38]** Implementei `rdd`, `sql`, `ml` e `nlp` com testes e
> registrei as decisões. Rodei a suíte novamente no container offline.

**Commit:** (21:43:11) — estágios `rdd`, `sql`, `ml` e `nlp`.

#### Bloco 3 — `dw`, `viz`, `pipeline` e `api`

> **[21:55]** No estágio `pipeline`, como encadeio as etapas de forma
> que uma falha não deixe dados pela metade?
>
> **IA:** Faça cada etapa ler a saída da anterior e só gravar seu resultado no
> final, quando tudo der certo. Assim, se algo falhar, a saída antiga continua
> íntegra e você pode reexecutar a etapa sem efeitos colaterais.
>
> **[22:14]** E como testo a API de verdade, além dos testes
> unitários?
>
> **IA:** Suba o serviço dentro do container e faça requisições HTTP reais aos
> endpoints, conferindo códigos de status e conteúdo das respostas.
>
> **[22:31]** Implementei `dw`, `viz`, `pipeline` e `api`. Rodei a
> suíte completa no container offline: **36 testes passando**. Também executei
> os 11 estágios ponta a ponta via `/app/run.sh` e fiz requisições HTTP reais
> contra a API.

**Commit:** (22:36:48) — estágios `dw`, `viz`, `pipeline` e `api`.

**Validação da Parte A (pelo autor):** 36 testes aprovados em ambiente
offline, execução ponta a ponta dos 11 estágios e chamadas HTTP reais à API.

---

### Sessão 4 — Parte B (AWS Learner Lab) (08/12/2026)

> **[22:41]** Preciso montar um ETL em arquitetura Medallion na AWS.
> Pode me explicar a ideia das camadas?
>
> **IA:** Na Medallion, a camada Bronze guarda os dados brutos como chegaram; a
> Silver guarda os dados limpos e padronizados; e a Gold guarda os dados
> agregados, prontos para análise. Registros que não passam nas regras de
> qualidade costumam ir para uma área de quarentena, em vez de serem
> descartados.
>
> **[22:50]** Como garanto que a quarentena funciona antes de rodar na
> nuvem?
>
> **IA:** Teste localmente injetando de propósito dados sujos (campos nulos,
> formatos inválidos, duplicados) e confira se eles vão para a quarentena.
> Documentar as regras num arquivo próprio também ajuda o avaliador a entender o
> critério.
>
> **[22:58]** E qual a sequência segura de comandos no Terraform?
>
> **IA:** Uma sequência comum é `terraform fmt -check` para o formato,
> `validate` para a sintaxe, `plan` para revisar o que será criado e só então
> `apply`. Fixar a versão do provider evita surpresas. Num ambiente de
> laboratório, rode `terraform destroy` ao final para não deixar recursos
> consumindo créditos.
>
> **[23:25]** Escrevi o Terraform com o provider `aws = 5.31.0`, o job
> PySpark em `aws-lab/job/etl_mercadofacil.py`, o `REGRAS_SILVER.md` e o
> `aws-lab/nuvem.md`. Testei a quarentena localmente com dados sujos, rodei
> `fmt -check`, `validate`, `plan` e `apply` em `us-east-1`. O Glue Job 4.0
> processou 5M eventos com status `SUCCEEDED` em 256 s. Fiz consultas no Console
> do Amazon Athena (prints próprios, mascarados) e finalizei com
> `terraform destroy` completo.

**Validação (pelo autor):** teste de quarentena com dados sujos, ciclo completo
do Terraform, execução real do Glue Job, consultas no Athena e destruição total
dos recursos.

**Commit:** (23:29:15) — infra Terraform, job PySpark Medallion,
evidências e análise de nuvem.

---

### Sessão 5 — Parte C (Documentação e gráficos) (08/12 – 09/12/2026)

> **[23:38]** Estou escrevendo o modelo dimensional. Qual a diferença
> prática entre tabela fato e tabela dimensão?
>
> **IA:** A tabela fato guarda os eventos mensuráveis (como vendas ou acessos),
> com métricas e chaves para as dimensões. As dimensões descrevem o contexto
> desses eventos, como cliente, produto e data. No esquema estrela, a fato fica
> no centro, ligada às dimensões.
>
> **[23:52]** Como posso validar o DDL sem subir um banco completo?
>
> **IA:** O SQLite é uma boa opção para isso: você executa o script e confirma
> que as tabelas e consultas rodam sem erro, sem precisar de servidor.
>
> **[00:04]** E nos gráficos, o que devo verificar?
>
> **IA:** Confira se cada gráfico tem título, eixos rotulados e unidades, e se
> o tipo escolhido combina com o dado (por exemplo, linha para evolução no
> tempo, barras para comparar categorias). Abrir cada imagem gerada é a forma
> mais segura de checar.
>
> **[00:18]** Escrevi `fundamentos.md`, `modelo-dimensional.md` e
> `modelo-dimensional.sql`, `visualizacao.md`, `analise.md` e `api.md`, e gerei
> os gráficos em `docs/img/`. Validei o DDL/SQL no SQLite, extraí as métricas de
> ML/NLP no container sobre os 5M eventos e 1,25M reviews e inspecionei cada
> gráfico PNG.

**Validação (pelo autor):** execução do DDL/SQL em SQLite, extração real das
métricas de ML/NLP e inspeção visual de todos os gráficos.

**Commit:** (00:22:39, 09/12) — documentação completa da Parte C,
modelo dimensional e gráficos.

---

### Síntese

A IA foi usada exclusivamente como **apoio ao aprendizado**: esclarecer
conceitos, indicar boas práticas e sugerir formas de validar o trabalho. A
**implementação, a execução e a validação** de todas as entregas foram feitas
pelo autor, com execução real dos testes em ambiente isolado, execução na nuvem
AWS e inspeção direta das saídas e evidências.
