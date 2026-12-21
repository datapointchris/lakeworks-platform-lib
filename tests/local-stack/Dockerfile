# The runtime AWS Glue 5.0 declares, reproduced rather than approximated. Debian bookworm's default
# JDK is the version Glue runs, so the base image and the JVM package agree without a backport
# repository.
FROM python:3.11-slim-bookworm

# Glue 5.0 ships Iceberg 1.7.1, and the client is held there. The README's local lakehouse section
# says why.
ARG ICEBERG_VERSION=1.7.1

RUN apt-get update \
    && apt-get install --yes --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/*

# The uv release CI and the uv-lock hook run, so the image resolves `pyproject.toml` the same way.
RUN pip install --no-cache-dir uv==0.12.24

WORKDIR /opt/lakeworks

# `pyproject.toml` is the dependency list, and this image holds no second copy of it. A package added
# to the `dev` extra arrives here on the next build, and the pyspark pin cannot drift from the one
# the project declares. The build context is the repository root so that this one file is reachable.
COPY pyproject.toml ./
RUN uv pip install --system --requirements pyproject.toml --extra dev

# Into Spark's own jars directory rather than left to `spark.jars.packages`. Package resolution
# reaches Maven on every session start, which turns building a session into a network call and lets
# the resolved version drift from the one named here.
#
# Two jars, and both are needed. The Spark runtime carries the Iceberg engine integration and the
# `S3FileIO` class; the AWS bundle carries the shaded SDK that class calls.
RUN jars="$(python -c 'import pathlib, pyspark; print(pathlib.Path(pyspark.__file__).parent / "jars")')" \
    && base='https://repo1.maven.org/maven2/org/apache/iceberg' \
    && curl -fsSL -o "${jars}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
    "${base}/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
    && curl -fsSL -o "${jars}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
    "${base}/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"

# The driver binds to an address it can resolve. Left unset, Spark picks the container hostname and
# the bind fails wherever that name does not resolve back.
ENV SPARK_LOCAL_IP=127.0.0.1

# The library is bind-mounted rather than installed, so an edit to `src/` is live in the next run
# with no rebuild.
ENV PYTHONPATH=/opt/lakeworks/src

# The mount is the developer's own checkout, which this user cannot write to. Both caches are
# disabled, because each would try to write there. Spark needs the user to have a name and a home.
RUN useradd --create-home --uid 10001 lakeworks
USER lakeworks
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTEST_ADDOPTS="-p no:cacheprovider"
