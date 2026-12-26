FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

ENV UV_SYSTEM_PYTHON=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# 1) Install exactly what uv.lock pins, into the system Python the app runs on.
#    (`uv sync` used to fill a .venv nothing ran from, and the project install
#    below then resolved every dependency fresh from PyPI.)
COPY pyproject.toml uv.lock README.md LICENSE.md ./
RUN uv export --frozen --no-dev --no-emit-project --no-header -o /tmp/requirements.txt \
 && uv pip install --no-cache -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt

# 2) Copy monorepo sources so the project can assemble bricks
COPY components ./components
COPY bases ./bases
COPY development/grpc_gen ./development/grpc_gen
COPY projects/ms_events_and_impacts ./projects/ms_events_and_impacts

# 3) Install the project package (this runs hatchling + hatch-polylith-bricks)
#    This is the crucial step that makes `ccdexplorer.*` importable.
RUN uv pip install --no-deps -e ./projects/ms_events_and_impacts

# Create a non-root user and group
RUN addgroup --system app && adduser --system --ingroup app app

# Ensure the user owns any writable paths you need (optional)
# RUN chown -R app:app /app

USER app

CMD ["python", "-m", "ccdexplorer.ms_events_and_impacts"]
#bump
