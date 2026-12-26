FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

ENV UV_SYSTEM_PYTHON=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/opt/dagster/dagster_home

WORKDIR /app
# Install exactly what uv.lock pins, into the system Python the app runs on.
# (`uv sync` used to fill a .venv nothing ran from, and the project install
# below then resolved every dependency fresh from PyPI.)
COPY pyproject.toml uv.lock README.md LICENSE.md ./
RUN apt-get update && apt-get install -y gcc libpq-dev \
 && pip install --no-cache-dir --upgrade pip setuptools wheel hatchling uv \
 && mkdir -p /root/.cache/uv && chmod -R 777 /root/.cache/uv \
 && test -f pyproject.toml || (echo "pyproject.toml missing in $(pwd)" && exit 1) \
 && uv export --frozen --no-dev --no-emit-project --no-header -o /tmp/requirements.txt \
 && uv pip install --no-cache -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt

# 2) Copy all sources required to assemble the Dagster project
COPY components ./components
COPY bases ./bases
COPY development/grpc_gen ./development/grpc_gen
COPY projects/dagster_paydays ./projects/dagster_paydays

# 3) Install the Dagster project as editable (important for brick discovery)
RUN uv pip install --no-deps -e ./projects/dagster_paydays

# 4) Create Dagster home directory
# 4) Create Dagster home early
RUN mkdir -p $DAGSTER_HOME

# 5) Create non-root user first
RUN addgroup --system app && adduser --system --ingroup app app

# 6) Fix permissions (after user exists)
RUN chown -R app:app $DAGSTER_HOME

# 7) Switch to user
USER app

# 6) Expose gRPC port for Dagster
EXPOSE 4000

# 7) Launch Dagster code location gRPC server
CMD ["dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "4000", "-m", "ccdexplorer.dagster_paydays.repository", "-a", "defs"]
