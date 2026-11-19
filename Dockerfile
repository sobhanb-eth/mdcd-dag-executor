FROM python:3.14-slim

WORKDIR /app
ENV PYTHONPATH=/app/src

# The package plus its test tools. No runtime dependencies (projects.md rule).
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir -e ".[dev]"

COPY tests ./tests
COPY benchmarks ./benchmarks
COPY examples ./examples
COPY ci ./ci

EXPOSE 8000

CMD ["bash", "ci/check.sh"]
