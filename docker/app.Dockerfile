# Imagen única de la aplicación: producer, consumer, pipeline y metabase-setup.
# Dependencias exactas desde uv.lock (uv sync --locked).
FROM python:3.14-slim

COPY --from=ghcr.io/astral-sh/uv:0.11.3 /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH"

WORKDIR /app

# 1) Solo dependencias (capa cacheable mientras no cambie uv.lock)
COPY pyproject.toml uv.lock .python-version README.md ./
RUN uv sync --locked --no-dev --no-install-project

# 2) Código del proyecto
COPY src ./src
COPY sql ./sql
COPY metabase ./metabase
RUN uv sync --locked --no-dev

ENTRYPOINT ["pipeline-clickstream"]
CMD ["--help"]
