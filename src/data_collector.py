from datetime import datetime
from pathlib import Path

import kagglehub
import pandas as pd
import requests


BASE_PATH = Path("landing_zone")
DATE_STR = datetime.now().strftime("%Y_%m_%d")


def setup_landing_zone():
    folders = ["idealista_ofertes", "accidents_guardia_urbana", "cens_locals"]
    for folder in folders:
        (BASE_PATH / folder).mkdir(parents=True, exist_ok=True)


def latest_cached_file(folder: str, prefix: str):
    pattern = f"{prefix}_*.parquet"
    files = sorted((BASE_PATH / folder).glob(pattern))
    return files[-1] if files else None


def should_skip_download(folder: str, prefix: str):
    target = BASE_PATH / folder / f"{prefix}_{DATE_STR}.parquet"
    if target.exists():
        print(f"S'utilitza el fitxer local existent: {target}")
        return True
    return False


def fallback_to_cache(folder: str, prefix: str, error: Exception):
    cached = latest_cached_file(folder, prefix)
    if cached is None:
        print(f"Error en el col·lector de {prefix}: {error}")
        return
    print(
        f"No s'ha pogut actualitzar {prefix} per xarxa ({error}). "
        f"S'utilitza la darrera còpia local: {cached}"
    )


def collect_idealista():
    if should_skip_download("idealista_ofertes", "idealista"):
        return

    try:
        print("Iniciant descàrrega del dataset d'Idealista des de Kaggle")
        download_path = Path(
            kagglehub.dataset_download("victorianomh/idealista-barcelona-raw-scraped-data")
        )
        csv_file = download_path / "clean_data.csv"

        if not csv_file.exists():
            print(f"Error: No s'ha trobat el fitxer {csv_file.name} a la descàrrega.")
            return

        df = pd.read_csv(csv_file)
        path = BASE_PATH / "idealista_ofertes" / f"idealista_{DATE_STR}.parquet"
        df.to_parquet(path, index=False)
        print(f"Dataset '{csv_file.name}' desat correctament a: {path}")
    except Exception as error:
        fallback_to_cache("idealista_ofertes", "idealista", error)


def collect_accidents():
    if should_skip_download("accidents_guardia_urbana", "accidents"):
        return

    url = (
        "https://opendata-ajuntament.barcelona.cat/data/api/action/datastore_search"
        "?resource_id=66f5e7e3-045b-4d19-b649-2eaea622ae93&limit=100000"
    )

    try:
        print("Iniciant consulta a l'API d'Accidents de la Guàrdia Urbana")
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()["result"]["records"]

        if not data:
            print("Avís: L'API d'accidents ha retornat una llista buida")
            return

        df = pd.DataFrame(data)
        path = BASE_PATH / "accidents_guardia_urbana" / f"accidents_{DATE_STR}.parquet"
        df.to_parquet(path, index=False)
        print(f"Dades d'accidents desades correctament amb {len(data)} registres a: {path}")
    except Exception as error:
        fallback_to_cache("accidents_guardia_urbana", "accidents", error)


def collect_cens():
    if should_skip_download("cens_locals", "cens"):
        return

    url = (
        "https://opendata-ajuntament.barcelona.cat/data/api/action/datastore_search"
        "?resource_id=38babeec-5c47-43d3-84e7-b13a4b89004f&limit=100000"
    )

    try:
        print("Iniciant consulta a l'API del Cens de Locals en planta baixa")
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        data = response.json()["result"]["records"]

        if not data:
            print("Avís: L'API del cens ha retornat una llista buida")
            return

        df = pd.DataFrame(data)
        path = BASE_PATH / "cens_locals" / f"cens_{DATE_STR}.parquet"
        df.to_parquet(path, index=False)
        print(f"Cens de locals desat correctament amb {len(data)} registres a: {path}")
    except Exception as error:
        fallback_to_cache("cens_locals", "cens", error)


if __name__ == "__main__":
    print(f"Executant pipeline d'ingesta per a la data: {DATE_STR}")
    setup_landing_zone()
    collect_idealista()
    collect_accidents()
    collect_cens()
    print("Procés d'ingesta finalitzat per a la Landing Zone")
