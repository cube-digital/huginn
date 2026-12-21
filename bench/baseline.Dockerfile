# Container image for the Python baseline, used only to compare deployment
# footprint (image size and cold start) with Huginn's image. Never deployed.
# Build from the repo root: docker build -f bench/baseline.Dockerfile -t huginn-baseline:bench .
FROM python:3.13-slim
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv
WORKDIR /app
COPY baseline/python/pyproject.toml baseline/python/uv.lock ./
RUN uv sync --locked --no-dev --no-install-project && rm /usr/local/bin/uv
COPY baseline/python/huginn_baseline.py ./
ENV PATH="/app/.venv/bin:$PATH"
USER nobody
EXPOSE 4318
ENTRYPOINT ["python", "huginn_baseline.py"]
