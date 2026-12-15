#!/usr/bin/env python3
"""
Producteur Kafka — flux météo TEMPS RÉEL.

Interroge l'API Open-Meteo (gratuite, sans clé) pour une liste de grandes
villes mondiales et publie chaque observation dans le topic Kafka `meteo-live`.
Le topic est créé explicitement au démarrage (3 partitions).
"""
import json
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("TOPIC", "meteo-live")
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "60"))
VILLES_FILE = os.environ.get("VILLES_FILE", "/app/villes.json")

WMO_CODES = {
    0: "Ciel dégagé", 1: "Principalement dégagé", 2: "Partiellement nuageux", 3: "Couvert",
    45: "Brouillard", 48: "Brouillard givrant", 51: "Bruine faible", 53: "Bruine modérée",
    55: "Bruine forte", 61: "Pluie faible", 63: "Pluie modérée", 65: "Pluie forte",
    71: "Neige faible", 73: "Neige modérée", 75: "Neige forte", 77: "Grains de neige",
    80: "Averses faibles", 81: "Averses modérées", 82: "Averses fortes",
    95: "Orage", 96: "Orage avec grêle faible", 99: "Orage avec grêle forte",
}


def ensure_topic():
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP,
                             request_timeout_ms=15000)
    try:
        admin.create_topics([NewTopic(name=TOPIC, num_partitions=3,
                                      replication_factor=1)])
        print(f"[producer] topic '{TOPIC}' créé (3 partitions)", flush=True)
    except TopicAlreadyExistsError:
        print(f"[producer] topic '{TOPIC}' déjà existant", flush=True)
    finally:
        admin.close()


def fetch_current(ville):
    params = {
        "latitude": ville["lat"],
        "longitude": ville["lon"],
        "current": "temperature_2m,relative_humidity_2m,apparent_temperature,"
                   "precipitation,weather_code,wind_speed_10m,wind_direction_10m,"
                   "surface_pressure,cloud_cover",
        "timezone": "UTC",
        "forecast_days": 1,
    }
    r = requests.get("https://api.open-meteo.com/v1/forecast",
                     params=params, timeout=20)
    r.raise_for_status()
    cur = r.json()["current"]
    return {
        "ville": ville["ville"],
        "pays": ville["pays"],
        "lat": ville["lat"],
        "lon": ville["lon"],
        "ts": cur["time"],                       # heure de la mesure (UTC)
        "temperature": cur["temperature_2m"],
        "temperature_ressentie": cur["apparent_temperature"],
        "humidity": cur["relative_humidity_2m"],
        "precipitation": cur["precipitation"],
        "weather_code": cur["weather_code"],
        "meteo": WMO_CODES.get(cur["weather_code"], f"code {cur['weather_code']}"),
        "windspeed": cur["wind_speed_10m"],
        "winddirection": cur["wind_direction_10m"],
        "pressure": cur["surface_pressure"],
        "cloudcover": cur["cloud_cover"],
        "ingest_ts": datetime.now(timezone.utc).isoformat(),
    }


def main():
    with open(VILLES_FILE) as f:
        villes = json.load(f)
    print(f"[producer] {len(villes)} villes suivies, poll toutes les "
          f"{POLL_SECONDS}s -> topic '{TOPIC}' @ {KAFKA_BOOTSTRAP}", flush=True)

    # attend que Kafka réponde
    for i in range(60):
        try:
            ensure_topic()
            break
        except Exception as e:  # noqa: BLE001
            print(f"[producer] Kafka pas prêt ({e}), retry {i+1}/60", flush=True)
            time.sleep(5)
    else:
        raise SystemExit("Kafka injoignable")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        linger_ms=200,
        acks="all",
    )

    n = 0
    while True:
        t0 = time.time()
        ok = 0
        for v in villes:
            msg = None
            for attempt in range(1, 7):
                try:
                    msg = fetch_current(v)
                    break
                except Exception as e:  # noqa: BLE001
                    print(f"[producer] erreur pour {v['ville']} (tentative {attempt}/6): "
                          f"{type(e).__name__}", flush=True)
                    time.sleep(min(2 * attempt, 10))
            if msg is not None:
                producer.send(TOPIC, key=msg["ville"], value=msg)
                ok += 1
        producer.flush()
        n += ok
        print(f"[producer] {ok}/{len(villes)} observations envoyées "
              f"(total={n}) à {datetime.now(timezone.utc).isoformat()}", flush=True)
        time.sleep(max(0, POLL_SECONDS - (time.time() - t0)))


if __name__ == "__main__":
    main()
