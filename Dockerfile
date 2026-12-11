# Python 3.11 on purpose: bacpypes 0.18 is built on asyncore, which was removed in Python 3.12.
FROM python:3.11-slim-trixie AS builder

RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

RUN pip install --no-cache-dir 'setuptools<81'

COPY . /src
WORKDIR /src

RUN pip install --no-cache-dir .


FROM python:3.11-slim-trixie

RUN useradd -m metricq

COPY --from=builder /opt/venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

USER metricq
# The device cache (--disk-cache-filename) is written to the working directory.
WORKDIR /home/metricq

ENTRYPOINT [ "metricq-source-bacnet" ]
