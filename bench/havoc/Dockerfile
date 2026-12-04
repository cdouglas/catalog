# The contention driver: a JRE and a build of fileio-catalog's test classes with their jars. BASE
# is any image with Java 17 on the PATH and apt-get: one the host has already (the fuzz image,
# ce-fuzz:latest) needs no pull. Plain `docker build` builds it (two stages, no BuildKit features).
ARG BASE=eclipse-temurin:17-jre

# labbook's CLI (pack.sh's LABBOOK; its commit and the wheel's digest in /app/provenance.env), in a
# virtual environment from the package's wheels alone: installed in a stage of its own, so that the
# image keeps the environment and not the wheels. The wheels are for the Python versions pack.sh's
# LAB_PY names; a base whose python3 is another fails here.
FROM ${BASE} AS labbook
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-venv \
    && rm -rf /var/lib/apt/lists/*
COPY wheels /wheels
RUN py=$(python3 -c 'import sys; print("cp%d%d" % sys.version_info[:2])') \
    && if ! ls /wheels | grep -q -- "-$py-"; then \
         echo "the package's wheels are for $(ls /wheels | grep -o -- '-cp3[0-9]*-' | sort -u \
           | tr -d - | tr '\n' ' ')but this base's python3 is $py: pack with LAB_PY set to its" \
           "version" >&2; \
         exit 1; \
       fi \
    && python3 -m venv /opt/labbook \
    && /opt/labbook/bin/pip install -q --no-cache-dir --no-index --find-links /wheels \
         -r /wheels/requirements.txt \
    && /opt/labbook/bin/pip install -q --no-cache-dir --no-index --no-deps /wheels/labbook-*.whl

FROM ${BASE}
# python3, for labbook's probe and CLI (the environment's interpreter is the base's python3), and
# git, with which lab run records the checkout of the build's commit (/app/src/fileio) whoever the
# container runs as
RUN missing=""; \
    for tool in python3 git; do command -v $tool > /dev/null || missing="$missing $tool"; done; \
    if [ -n "$missing" ]; then \
      apt-get update && apt-get install -y --no-install-recommends $missing \
      && rm -rf /var/lib/apt/lists/*; \
    fi \
    && git config --system --add safe.directory '*'
COPY --from=labbook /opt/labbook /opt/labbook
# lab run records a measurement with no harness of its own (paper u1's JMH runs: run.sh u1)
RUN ln -s /opt/labbook/bin/lab /usr/local/bin/lab && lab run --help > /dev/null
COPY app /app
COPY bench-entry /usr/local/bin/bench-entry
# labbook's probe (pack.sh's LABBOOK; its commit in /app/provenance.env): the drivers run it inside
# the container for each manifest's labbook block (the machine's record) and each run's
# interference.jsonl (the host's load). The build fails without a python3 that runs it (3.8 on).
ENV LAB_ENVPROBE=/app/labbook/envprobe.py
RUN python3 "$LAB_ENVPROBE" --help > /dev/null
ENTRYPOINT ["bench-entry"]
