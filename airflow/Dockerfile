FROM apache/airflow:2.5.1-python3.10

USER root

# 1. FIX: Ignore SSL errors for APT (System packages)
RUN echo "Acquire::https::Verify-Peer \"false\";" > /etc/apt/apt.conf.d/99insecure \
    && echo "Acquire::ssl::Verify-Peer \"false\";" >> /etc/apt/apt.conf.d/99insecure

# Install system dependencies
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        gcc \
        build-essential \
        libpq-dev \
        libssl-dev \
        libxml2-dev \
        libxslt1-dev \
        zlib1g-dev \
        ca-certificates \
        curl \
        git \
    && update-ca-certificates \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && rm /etc/apt/apt.conf.d/99insecure

USER airflow
WORKDIR /opt/airflow

COPY requirements.txt /requirements.txt

# 2. FIX: Ignore SSL errors for PIP (Python packages)

RUN pip install --no-cache-dir --trusted-host pypi.org --trusted-host files.pythonhosted.org --upgrade pip \
    && pip install --no-cache-dir --trusted-host pypi.org --trusted-host files.pythonhosted.org -r /requirements.txt

ENV PYTHONPATH=/opt/airflow:/opt/airflow/etl