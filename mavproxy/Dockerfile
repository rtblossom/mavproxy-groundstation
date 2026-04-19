FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        libxml2-dev \
        libxslt1-dev \
        libffi-dev \
        libssl-dev \
        python3-dev \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
        future \
        pymavlink \
        MAVProxy

RUN useradd --system --uid 10002 --create-home --shell /usr/sbin/nologin mavproxy

USER mavproxy
WORKDIR /home/mavproxy

ENV MAVPROXY_MASTER="udpin:0.0.0.0:14551" \
    MAVPROXY_OUT="udpout:collector:14550" \
    MAVPROXY_EXTRA=""

ENTRYPOINT ["/bin/sh", "-c", "exec mavproxy.py --master=\"$MAVPROXY_MASTER\" --out=\"$MAVPROXY_OUT\" --non-interactive --daemon $MAVPROXY_EXTRA"]
