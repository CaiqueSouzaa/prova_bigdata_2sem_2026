# Decisões técnicas

> Template. Apague as instruções em itálico e preencha tudo com as **suas**
> escolhas. Cada estágio e cada parte da nuvem precisa de uma entrada.
> Argumentos genéricos ("é a mais usada", "é mais fácil") não pontuam.
> Use fatos dos dados da MercadoFacil: tamanho, formato, cardinalidade,
> distribuição, custo, tempo medido.

## Como preencher uma entrada

| Campo | O que escrever |
|---|---|
| **Problema** | O que o estágio precisa resolver, em uma frase, com o contexto dos dados. |
| **Escolha** | O que você usou (ferramenta, API, técnica ou modelo) e como ficou o desenho. |
| **Alternativas consideradas** | Ao menos uma outra opção real, e o que ela faria diferente. |
| **Por que a escolha** | Argumentos ligados ao problema e aos dados, com números ou testes seus quando possível. |
| **Limitações e riscos** | Onde a sua escolha falha, fica cara ou não escala. |
| **O que mudaria em outro cenário** | Que mudança nos dados ou nos requisitos faria você trocar de escolha. |

### Exemplo de forma (domínio fictício, não faz parte da prova)

> **Problema:** deduplicar 2 milhões de cadastros de clientes de uma rede de
> farmácias que chegam em CSV diário.
> **Escolha:** chave composta de CPF normalizado e data de nascimento, mantendo o registro mais recente.
> **Alternativas consideradas:** comparação aproximada de nomes.
> **Por que a escolha:** 98% dos registros têm CPF válido (medido em 50 mil
> linhas), a chave exata é determinística e roda em uma passada. A comparação aproximada custaria
> comparações quadráticas sem ganho para esses 98%.
> **Limitações e riscos:** os 2% sem CPF não são deduplicados; CPF digitado errado gera duplicata.
> **O que mudaria:** se a proporção sem CPF passasse de 10%, eu avaliaria combinar com comparação aproximada.

---

## Ambiente de execução (Dockerfile e `run.sh`)

- **Problema:** construir uma imagem Docker 100% reproduzível contendo Python 3.10, JDK 17 e as versões fixadas em `requirements.txt` (`pyspark==3.5.1`, `pyarrow==15.0.2`, `pandas==2.2.2`, `numpy==1.26.4`, `scikit-learn==1.4.2`, `pytest==8.2.2`, `hypothesis==6.168.0`), capaz de executar `./run.sh` a partir de qualquer diretório em ambiente offline e sem credenciais AWS.
- **Escolha:** imagem base `python:3.10-slim-bookworm` (Debian 12 fixado), com instalação via `apt-get` apenas de `openjdk-17-jdk-headless` e `procps`, symlink arquitetural `/usr/lib/jvm/java-17` (compatível com `amd64` e `arm64`), `SPARK_LOCAL_IP=127.0.0.1`, instalação das dependências Python em camada dedicada com `--no-cache-dir` e normalização de fim de linha LF + permissão executável em `run.sh` (que usa `SCRIPT_DIR` e `exec python3 -m src.cli "$@"`).
- **Alternativas consideradas:** (1) imagem `python:3.10-slim` sem fixar a distribuição Debian (tag flutuante que pode migrar para Debian Trixie, onde `openjdk-17` sai dos repositórios padrão); (2) imagem `eclipse-temurin:17-jdk` instalando Python 3.10 manualmente ou via `deadsnakes`; (3) imagem `python:3.10-alpine` (musl libc), onde rodas pré-compiladas `manylinux` de `pyarrow`, `numpy`, `pandas` e `scikit-learn` frequentemente falham ou exigem compilação C/C++ pesada.
- **Por que a escolha:** `python:3.10-slim-bookworm` combina glibc (compatibilidade imediata com *wheels* `manylinux` de `pyarrow==15.0.2` e `scikit-learn==1.4.2`, evitando compilação lenta), presença garantida de `openjdk-17-jdk-headless` nos repositórios estáveis do Debian Bookworm e tamanho reduzido em relação à imagem Debian completa. O pacote `procps` evita falhas internas dos scripts do Spark que invocam `ps`; `SPARK_LOCAL_IP=127.0.0.1` impede erros de resolução de hostname em containers sem rede; e `exec` no `run.sh` repassa sinais (`SIGTERM`/`SIGINT`) diretamente ao processo Python, essencial para o encerramento limpo do estágio `api`.
- **Limitações e riscos:** `openjdk-17-jdk-headless` soma ~250 MB à imagem final em comparação a um JRE mínimo, mas foi escolhido por atender literalmente ao requisito de JDK 17 (incluindo `javac`). A imagem não embute serviços externos (como Kafka ou MongoDB), o que condiciona os estágios `stream` e `nosql` a soluções embutidas e offline no container.
- **O que mudaria em outro cenário:** em produção multi-serviço com cluster dedicado, separaria a imagem de processamento Spark/JVM (baseada na imagem oficial do Apache Spark) da imagem leve da API HTTP (apenas Python slim, sem JDK), reduzindo tempo de deploy e superfície de ataque.

---

## wordcount
- **Problema:**
- **Escolha:**
- **Alternativas consideradas:**
- **Por que a escolha:**
- **Limitações e riscos:**
- **O que mudaria em outro cenário:**

## stream
(mesmos campos)

## NoSQL
(mesmos campos)

## RDD
(mesmos campos)

## SQL
(mesmos campos)

## ML
(mesmos campos)

## NLP
(mesmos campos)

## DW
(mesmos campos)

## visualização
(mesmos campos)

## pipeline integrado
(mesmos campos)

## api
(mesmos campos)

## Nuvem (AWS)
Uma entrada para cada decisão abaixo, com os mesmos campos:
- Alternativa ao recurso bloqueado para criar o bucket
- Definição e propósito de cada camada (`raw`, `silver`, `gold`)
- Regras de validação da silver e tratamento dos rejeitados
- Escolha das tabelas gold
- Tipo e número de workers do job
- Organização física dos dados comparada no Athena
