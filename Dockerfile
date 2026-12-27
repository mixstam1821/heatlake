# Airflow and the pipeline have separate Python environments, because Airflow and dbt pin
# conflicting versions of the same libraries. Airflow only calls the `heatlake` command.
FROM apache/airflow:3.4.1-python3.12

# Spark 3.5 supports Java 17, the version AWS Glue 5.1 uses too.
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv

USER root
RUN mkdir -p /opt/heatlake /opt/python && chown -R airflow:0 /opt/heatlake /opt/python
USER airflow

ENV JAVA_HOME=/opt/java \
    UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_LINK_MODE=copy
WORKDIR /opt/heatlake

# Dependencies first, so that editing the code does not reinstall them.
COPY --chown=airflow:0 pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --extra aws --no-install-project --no-cache
COPY --chown=airflow:0 heatlake ./heatlake
COPY --chown=airflow:0 warehouse ./warehouse
RUN uv sync --frozen --no-dev --extra aws --no-cache

USER root
RUN ln -s /opt/heatlake/.venv/bin/heatlake /usr/local/bin/heatlake
USER airflow
WORKDIR /opt/airflow
