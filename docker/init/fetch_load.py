#!/usr/bin/env python3
"""
fetch_load.py — appelé par init.sh (conteneur `init`).

1. Télécharge les métadonnées + les fichiers bruts .dly NOAA GHCN-Daily
   dans le volume Docker `raw-data` (/data/raw).
2. Copie les fichiers BRUTS dans HDFS via l'API REST WebHDFS :
       /raw/meta/...   (stations, inventaire, pays, readme)
       /raw/dly/...    (1 fichier .dly par station, ~4,4 Go)
3. Télécharge le CSV BRUT éCO2mix national (RTE / data.gouv.fr,
   « Données éCO2mix nationales consolidées et définitives ») et le copie
   dans HDFS /raw/energie/ — consommation électrique France au pas 30 min.
4. Crée les répertoires applicatifs HDFS et pose le flag /raw/_READY.
"""
import os
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

RAW_DIR = os.environ.get("RAW_DIR", "/data/raw")
STATIONS_FILE = os.environ.get("STATIONS_FILE", "/app/data/stations.txt")
NOAA_BASE = os.environ.get("NOAA_BASE", "https://www.ncei.noaa.gov/pub/data/ghcn/daily")
WEBHDFS_URL = os.environ.get("WEBHDFS_URL", "http://namenode:9870")
NB_THREADS = int(os.environ.get("NB_THREADS", "12"))

META_FILES = {
    "ghcnd-stations.txt": f"{NOAA_BASE}/ghcnd-stations.txt",
    "ghcnd-inventory.txt": f"{NOAA_BASE}/ghcnd-inventory.txt",
    "ghcnd-countries.txt": f"{NOAA_BASE}/ghcnd-countries.txt",
    "readme.txt": f"{NOAA_BASE}/readme.txt",
    # fichier BINAIRE (PDF) : données non textuelles stockées aussi dans HDFS
    "GHCND_documentation.pdf":
        "https://www.ncei.noaa.gov/data/global-historical-climatology-network-daily/doc/GHCND_documentation.pdf",
}

# Données éCO2mix nationales consolidées et définitives (data.gouv.fr)
# https://www.data.gouv.fr/datasets/donnees-eco2mix-nationales-consolidees-et-definitives
# ressource CSV servie par l'ODRE (OpenData Réseaux Énergies), séparateur `;`
ECO2MIX_URL = os.environ.get(
    "ECO2MIX_URL",
    "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/"
    "eco2mix-national-cons-def/exports/csv?delimiter=%3B")
ECO2MIX_FILE = "eco2mix-national-cons-def.csv"

TIMEOUT = 180
RETRIES = 5


def human(n: float) -> str:
    for unit in ("o", "Ko", "Mo", "Go", "To"):
        if n < 1024 or unit == "To":
            return f"{n:.2f} {unit}"
        n /= 1024
    return f"{n:.2f} To"


# ------------------------------------------------------------- WebHDFS REST
def hdfs_exists(remote_path: str) -> bool:
    try:
        r = requests.get(f"{WEBHDFS_URL}/webhdfs/v1{remote_path}?op=GETFILESTATUS",
                         timeout=30)
        return r.status_code == 200
    except Exception:  # noqa: BLE001
        return False


def hdfs_put(remote_path: str, op: str, data=None, local_file: str = None):
    """PUT WebHDFS : le NameNode répond 307 -> Location sur le DataNode."""
    url = f"{WEBHDFS_URL}/webhdfs/v1{remote_path}?op={op}&overwrite=true"
    r = requests.put(url, allow_redirects=False, timeout=TIMEOUT)
    r.raise_for_status()                      # 307 attendu
    loc = r.headers["Location"]
    if local_file:
        with open(local_file, "rb") as f:
            r2 = requests.put(loc, data=f, timeout=TIMEOUT)
    else:
        r2 = requests.put(loc, data=data or b"", timeout=TIMEOUT)
    r2.raise_for_status()
    return r2


def hdfs_makedirs(remote_path: str):
    requests.put(f"{WEBHDFS_URL}/webhdfs/v1{remote_path}?op=MKDIRS",
                 allow_redirects=False, timeout=TIMEOUT).raise_for_status()


def hdfs_upload(local: str, remote: str):
    hdfs_put(remote, "CREATE", local_file=local)


def hdfs_write(remote: str, data: bytes):
    hdfs_put(remote, "CREATE", data=data)


# ---------------------------------------------------------------- download
def download(url: str, dest: str) -> int:
    """Télécharge url -> dest avec retry, retourne la taille en octets."""
    last_err = None
    for attempt in range(1, RETRIES + 1):
        try:
            with requests.get(url, stream=True, timeout=TIMEOUT) as r:
                r.raise_for_status()
                tmp = dest + ".part"
                size = 0
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        if chunk:
                            f.write(chunk)
                            size += len(chunk)
                os.replace(tmp, dest)
                return size
        except Exception as e:  # noqa: BLE001
            last_err = e
            wait = min(2 ** attempt, 30)
            print(f"  [retry {attempt}/{RETRIES}] {os.path.basename(dest)} -> {e} "
                  f"(attente {wait}s)", flush=True)
            time.sleep(wait)
    raise RuntimeError(f"Échec téléchargement {url}: {last_err}")


def main() -> int:
    meta_dir = os.path.join(RAW_DIR, "meta")
    dly_dir = os.path.join(RAW_DIR, "dly")
    energie_dir = os.path.join(RAW_DIR, "energie")
    os.makedirs(meta_dir, exist_ok=True)
    os.makedirs(dly_dir, exist_ok=True)
    os.makedirs(energie_dir, exist_ok=True)

    # ------------------------------------------------------------------ meta
    print(f"[1/4] Métadonnées NOAA -> {meta_dir}", flush=True)
    total = 0
    for name, url in META_FILES.items():
        dest = os.path.join(meta_dir, name)
        if os.path.exists(dest) and os.path.getsize(dest) > 0:
            print(f"  (déjà présent) {name}", flush=True)
            total += os.path.getsize(dest)
            continue
        size = download(url, dest)
        total += size
        print(f"  {name}: {human(size)}", flush=True)

    # ------------------------------------------------------- stations .dly
    with open(STATIONS_FILE) as f:
        stations = [s.strip() for s in f if s.strip()]
    print(f"[2/4] {len(stations)} fichiers .dly bruts -> {dly_dir}", flush=True)
    t0 = time.time()

    def fetch(sid: str) -> int:
        dest = os.path.join(dly_dir, f"{sid}.dly")
        if os.path.exists(dest) and os.path.getsize(dest) > 0:
            return os.path.getsize(dest)
        return download(f"{NOAA_BASE}/all/{sid}.dly", dest)

    done = 0
    with ThreadPoolExecutor(max_workers=NB_THREADS) as ex:
        futures = [ex.submit(fetch, sid) for sid in stations]
        for fut in as_completed(futures):
            total += fut.result()
            done += 1
            if done % 100 == 0 or done == len(stations):
                print(f"  {done}/{len(stations)} fichiers, {human(total)} au total, "
                      f"{time.time()-t0:.0f}s écoulées", flush=True)
    print(f"[2/4] téléchargement terminé: {human(total)} en {time.time()-t0:.0f}s",
          flush=True)

    # ------------------------------------------- éCO2mix (énergie France)
    eco_dest = os.path.join(energie_dir, ECO2MIX_FILE)
    print(f"[2b/4] éCO2mix national (RTE, data.gouv.fr) -> {eco_dest}", flush=True)
    if os.path.exists(eco_dest) and os.path.getsize(eco_dest) > 0:
        print(f"  (déjà présent) {ECO2MIX_FILE}", flush=True)
        total += os.path.getsize(eco_dest)
    else:
        size = download(ECO2MIX_URL, eco_dest)
        total += size
        print(f"  {ECO2MIX_FILE}: {human(size)}", flush=True)

    # ---------------------------------------------------------- upload HDFS
    print(f"[3/4] Copie des fichiers BRUTS vers HDFS via WebHDFS ({WEBHDFS_URL})",
          flush=True)
    for d in ("/raw/dly", "/raw/meta", "/raw/energie", "/results", "/models",
              "/streaming", "/checkpoints"):
        hdfs_makedirs(d)

    jobs = [(os.path.join(meta_dir, name), f"/raw/meta/{name}")
            for name in META_FILES]
    jobs += [(os.path.join(dly_dir, f"{sid}.dly"), f"/raw/dly/{sid}.dly")
             for sid in stations]
    jobs.append((eco_dest, f"/raw/energie/{ECO2MIX_FILE}"))

    def up_one(job):
        loc, rem = job
        if hdfs_exists(rem):                 # idempotent : déjà dans HDFS
            return os.path.getsize(loc)
        hdfs_upload(loc, rem)
        return os.path.getsize(loc)

    t0 = time.time()
    up = 0
    with ThreadPoolExecutor(max_workers=8) as ex:
        futures = [ex.submit(up_one, j) for j in jobs]
        for i, fut in enumerate(as_completed(futures), 1):
            up += fut.result()
            if i % 100 == 0 or i == len(jobs):
                print(f"  upload HDFS: {i}/{len(jobs)} fichiers, {human(up)}, "
                      f"{time.time()-t0:.0f}s", flush=True)
    print(f"[3/4] upload HDFS terminé: {human(up)} en {time.time()-t0:.0f}s",
          flush=True)

    # ------------------------------------------------------------- flag OK
    print("[4/4] Pose du flag /raw/_READY", flush=True)
    hdfs_write("/raw/_READY",
               f"ready at {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}\n".encode())
    hdfs_write("/raw/_STATS.txt",
               f"stations={len(stations)}\nraw_bytes={total}\n".encode())

    print(f"OK: {len(stations)} stations, {human(total)} de données brutes "
          f"dans HDFS /raw", flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(1)
