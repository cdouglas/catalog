# The contention driver: a JRE and a build of fileio-catalog's test classes with their jars. BASE
# is any image with Java 17 on the PATH: one the host has already (the fuzz image, ce-fuzz:latest)
# needs no pull.
ARG BASE=eclipse-temurin:17-jre
FROM ${BASE}
# python3, for labbook's probe, unless the base has one
RUN if ! command -v python3 > /dev/null && command -v apt-get > /dev/null; then \
      apt-get update && apt-get install -y --no-install-recommends python3 \
      && rm -rf /var/lib/apt/lists/*; \
    fi
COPY app /app
COPY bench-entry /usr/local/bin/bench-entry
# labbook's probe (pack.sh's LABBOOK; its commit in /app/provenance.env): the drivers run it inside
# the container for each manifest's labbook block (the machine's record) and each run's
# interference.jsonl (the host's load). The build fails without a python3 that runs it (3.8 on).
ENV LAB_ENVPROBE=/app/labbook/envprobe.py
RUN python3 "$LAB_ENVPROBE" --help > /dev/null
ENTRYPOINT ["bench-entry"]
