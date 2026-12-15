FROM python:3.12-slim

RUN pip install --no-cache-dir kafka-python-ng==2.2.3 requests==2.32.3

WORKDIR /app
COPY producer/meteo_producer.py /app/meteo_producer.py
COPY producer/villes.json /app/villes.json

CMD ["python3", "/app/meteo_producer.py"]
