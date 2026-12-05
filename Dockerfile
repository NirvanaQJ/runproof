FROM python:3.14-slim-bookworm

WORKDIR /app
COPY requirements.txt requirements-server.txt ./
RUN python -m pip install --no-cache-dir -r requirements-server.txt \
    && groupadd --gid 10001 runproof \
    && useradd --uid 10001 --gid runproof --no-create-home runproof \
    && install -d -m 0700 -o runproof -g runproof /var/lib/runproof /var/lib/runproof/pending
COPY runproof/ runproof/
COPY examples/ examples/

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER runproof
