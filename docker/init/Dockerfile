FROM python:3.12-slim

RUN pip install --no-cache-dir requests==2.32.3

WORKDIR /app
COPY init.sh /app/init.sh
COPY docker/init/fetch_load.py /app/fetch_load.py
COPY data/stations.txt /app/data/stations.txt

CMD ["bash", "/app/init.sh"]
