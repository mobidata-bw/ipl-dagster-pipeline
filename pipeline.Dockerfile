# syntax = docker/dockerfile:1

# Build all wheels (incl. packages without prebuilt wheels for this platform) in a
# separate stage, so compiler and -dev packages stay out of the final image.
# The GDAL Python bindings are built against the OS libgdal: the PyPI GDAL package is
# source-only and requires libgdal >= its own version, so we use the version the OS ships.
FROM python:3.14-slim AS wheel-build

RUN apt-get update && apt-get install -y --no-install-recommends \
	build-essential \
	libgdal-dev \
	&& rm -rf /var/lib/apt/lists/*

COPY requirements-pipeline.txt requirements-pipeline-gdal.txt /tmp/

RUN --mount=type=cache,target=/root/.cache/pip \
	echo "GDAL==$(gdal-config --version)" > /tmp/constraints-gdal.txt \
	&& pip wheel --wheel-dir /wheels -c /tmp/constraints-gdal.txt \
		-r /tmp/requirements-pipeline.txt -r /tmp/requirements-pipeline-gdal.txt

FROM python:3.14-slim

LABEL org.opencontainers.image.title="MobiData-BW Data Pipeline API"
LABEL org.opencontainers.image.authors="Holger Bruch <hb@mfdz.de>, MobiData-BW IPL contributors <mobidata-bw@nvbw.de>"
LABEL org.opencontainers.image.documentation="https://github.com/mobidata-bw/ipl-dagster-pipeline"
LABEL org.opencontainers.image.source="https://github.com/mobidata-bw/ipl-dagster-pipeline"
LABEL org.opencontainers.image.licenses="(EUPL-1.2)"

WORKDIR /opt/dagster/app

# libgdal36 is trixie's GDAL 3.10 runtime library; keep in sync with the base image's Debian release
RUN apt-get update && apt-get install -y --no-install-recommends \
	libgdal36 \
	lftp expect \
	&& rm -rf /var/lib/apt/lists/*

# Checkout and install dagster libraries needed to run the gRPC server
# exposing your repository to dagit and dagster-daemon, and to load the DagsterInstance
COPY requirements-pipeline.txt requirements-pipeline-gdal.txt /opt/dagster/app

# Install requirements from the wheels built above
RUN --mount=type=bind,from=wheel-build,source=/wheels,target=/wheels \
	pip install --no-cache-dir --no-index --find-links /wheels \
		-r requirements-pipeline.txt -r requirements-pipeline-gdal.txt

# Add repository code
COPY pipeline/ /opt/dagster/app/pipeline/
COPY scripts/ /opt/dagster/app/scripts/

# Run dagster gRPC server on port 4000

EXPOSE 4000

HEALTHCHECK --interval=3s --timeout=1s --start-period=2s --retries=20 CMD ["/usr/local/bin/dagster", "api", "grpc-health-check", "-p", "4000"]

# CMD allows this to be overridden from run launchers or executors that want
# to run other commands against your repository
CMD ["dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "4000", "-m", "pipeline"]
