FROM python:3.10-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    JAVA_HOME=/usr/lib/jvm/java-17 \
    SPARK_LOCAL_IP=127.0.0.1

# Instala JDK 17 (requisito do PySpark 3.5.1 e do enunciado) e procps (utilizado pelos scripts do Spark)
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        procps \
    && ln -s "/usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture)" "${JAVA_HOME}" \
    && rm -rf /var/lib/apt/lists/*

ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /app

# Instala primeiro as dependencias Python pinadas para aproveitar cache de camadas
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Copia o codigo do repositorio e garante permissao e quebra de linha LF nos scripts shell
COPY . /app
RUN sed -i 's/\r$//' /app/run.sh /app/aws-lab/scripts/*.sh \
    && chmod +x /app/run.sh /app/aws-lab/scripts/*.sh

ENTRYPOINT []
CMD ["bash"]

