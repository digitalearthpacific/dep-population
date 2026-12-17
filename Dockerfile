FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim AS app
# rasterio's bundled GDAL needs expat, which the slim image leaves out
RUN apt-get update && apt-get install -y --no-install-recommends libexpat1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /code
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
ENV PATH="/code/.venv/bin:$PATH" PYTHONUNBUFFERED=1

COPY dep_population dep_population

# Test image: adds pytest and the tests. CI runs it before pushing the image.
# Only offline tests run, because the Pacific Data Hub blocks scripted downloads.
FROM app AS test
RUN uv sync --frozen --no-install-project
COPY tests tests
CMD ["pytest", "-m", "not network"]

# The image Argo runs. It is the last stage, so a plain `docker build` makes it.
FROM app
