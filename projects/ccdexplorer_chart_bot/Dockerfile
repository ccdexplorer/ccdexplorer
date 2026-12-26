FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

ENV UV_SYSTEM_PYTHON=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install exactly what uv.lock pins, into the system Python the app runs on.
# (`uv sync` used to fill a .venv nothing ran from, and the project install
# below then resolved every dependency fresh from PyPI.)
COPY pyproject.toml uv.lock README.md LICENSE.md ./
RUN uv export --frozen --no-dev --no-emit-project --no-header -o /tmp/requirements.txt \
 && uv pip install --no-cache -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt

COPY components ./components
COPY bases ./bases
COPY projects/ccdexplorer_chart_bot ./projects/ccdexplorer_chart_bot

RUN uv pip install --no-deps -e ./projects/ccdexplorer_chart_bot

RUN addgroup --system app && adduser --system --ingroup app app
USER app

CMD ["python", "-m", "ccdexplorer.ccdexplorer_chart_bot"]
