# RNAHarness on AgentArts runtime — ARM64 build.
#
# The dev machine cannot pull images (Docker Desktop's wincred backend fails in
# a detached session), so the base is a Debian bookworm arm64 rootfs imported
# with `docker import` from a TUNA lxc-images mirror, tagged arm-base:bookworm.
# Python therefore comes from Debian (3.11), not from a python:* image.
#
# Build with DOCKER_DEFAULT_PLATFORM=linux/arm64 (QEMU emulation on x86).

FROM arm-base:bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONIOENCODING=utf-8 \
    PORT=8080 \
    RNAHARNESS_ENTITY_DB=/app/data/entities.sqlite \
    RNAHARNESS_EVIDENCE_DB=/app/data/evidence.sqlite \
    PATH=/opt/venv/bin:$PATH

RUN set -eux; \
    for f in /etc/apt/sources.list /etc/apt/sources.list.d/*.list /etc/apt/sources.list.d/*.sources; do \
        [ -f "$f" ] || continue; \
        sed -i 's|deb.debian.org|mirrors.tuna.tsinghua.edu.cn|g; s|security.debian.org|mirrors.tuna.tsinghua.edu.cn|g' "$f"; \
    done; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
        python3 python3-venv ca-certificates passwd tzdata; \
    rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/venv

RUN groupadd -g 1000 appuser \
 && useradd -u 1000 -g 1000 -m -s /bin/bash appuser

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt \
        -i https://pypi.tuna.tsinghua.edu.cn/simple \
    || pip install --no-cache-dir -r requirements.txt \
        -i https://pypi.org/simple

COPY rnaharness ./rnaharness
COPY server.py ./
COPY data ./data

RUN chown -R appuser:appuser /app && chmod -R a+rX /app

EXPOSE 8080
USER appuser

HEALTHCHECK --interval=30s --timeout=5s --start-period=25s --retries=3 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/ping', timeout=4).status==200 else 1)"

CMD ["python", "server.py"]
