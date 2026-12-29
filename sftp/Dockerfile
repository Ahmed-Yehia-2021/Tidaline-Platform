FROM atmoz/sftp:debian

RUN apt-get update && apt-get install -y python3 python3-venv \
    && python3 -m venv /opt/venv

COPY requirements.txt /tmp/requirements.txt
RUN /opt/venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt

COPY upload_hdfs.py /scripts/upload_hdfs.py