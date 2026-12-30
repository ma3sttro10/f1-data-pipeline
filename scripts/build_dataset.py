"""
Construit le jeu de donnees F1 pour le dashboard Streamlit.

Source : API Jolpica (compatible Ergast) - https://api.jolpi.ca/ergast/f1
API REST publique, fiable, sans authentification. Donne les resultats de course,
les classements et les pit stops. Ecrit des fichiers Parquet dans ./data/ que le
dashboard lit directement : aucune base de donnees ni Docker requis.

Usage:
    python scripts/build_dataset.py                    # 2023 + 2024, tous les GP
    python scripts/build_dataset.py --years 2024       # une seule saison
    python scripts/build_dataset.py --years 2024 --rounds 1 2 3   # test rapide
"""

import argparse
import logging
import time
from pathlib import Path

import pandas as pd
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
BASE = "https://api.jolpi.ca/ergast/f1"
DEFAULT_YEARS = [2023, 2024]
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "f1-data-pipeline/1.0"})


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Construit le dataset F1 (Parquet) pour Streamlit")
    p.add_argument("--years", type=int, nargs="*", help="Saisons a recuperer (defaut: 2023 2024)")
    p.add_argument("--rounds", type=int, nargs="*", help="Numeros de GP a limiter (test)")
    return p.parse_args()


def fetch(path: str, limit: int = 100) -> dict:
    """Appelle l'API Jolpica avec backoff exponentiel sur rate-limit (429)."""
    url = f"{BASE}/{path}.json?limit={limit}"
    for attempt in range(6):
        resp = SESSION.get(url, timeout=30)
        if resp.status_code == 429:  # rate limited : attente croissante
            wait = 5 * (attempt + 1)
            logger.info("  429 rate-limit, pause %ss...", wait)
            time.sleep(wait)
            continue
        resp.raise_for_status()
        time.sleep(0.8)  # throttle poli entre appels reussis
        return resp.json()["MRData"]
    resp.raise_for_status()
    return {}


def get_schedule(year: int) -> dict[int, str]:
    """Retourne {round: nom_du_GP} pour une saison."""
    races = fetch(f"{year}")["RaceTable"]["Races"]
    return {int(r["round"]): r["raceName"] for r in races}


def get_race_results(year: int, rnd: int, gp_name: str) -> list[dict]:
    races = fetch(f"{year}/{rnd}/results")["RaceTable"]["Races"]
    if not races:
        return []
    rows = []
    for res in races[0].get("Results", []):
        drv = res["Driver"]
        code = drv.get("code") or drv["driverId"][:3].upper()
        name = f"{drv.get('givenName', '')} {drv.get('familyName', '')}".strip()
        points = float(res.get("points", 0) or 0)
        pos = res.get("position")
        rows.append({
            "year": year,
            "round": rnd,
            "gp_name": gp_name,
            "driver_id": code.upper(),
            "driver_name": name or code,
            "team": res["Constructor"]["name"],
            "position": int(pos) if pos and pos.isdigit() else None,
            "points": points,
            "status": res.get("status", ""),
        })
    return rows


def get_pit_stops(year: int, rnd: int, gp_name: str, code_by_id: dict) -> list[dict]:
    try:
        races = fetch(f"{year}/{rnd}/pitstops", limit=200)["RaceTable"]["Races"]
    except Exception as exc:
        logger.warning("  pit stops indisponibles %s #%s : %s", year, rnd, exc)
        return []
    if not races:
        return []
    rows = []
    for ps in races[0].get("PitStops", []):
        driver_id = ps["driverId"]
        dur = ps.get("duration")
        try:
            dur_sec = float(dur) if dur else None
        except ValueError:
            dur_sec = None  # format mm:ss.xxx occasionnel
            if dur and ":" in dur:
                m, s = dur.split(":")
                dur_sec = int(m) * 60 + float(s)
        rows.append({
            "year": year,
            "round": rnd,
            "gp_name": gp_name,
            "driver_id": code_by_id.get(driver_id, driver_id[:3]).upper(),
            "lap_number": int(ps.get("lap", 0)),
            "stop_number": int(ps.get("stop", 0)),
            "pit_duration_sec": dur_sec,
        })
    return rows


def driver_code_map(year: int) -> dict[str, str]:
    """{driverId: code} pour relier les pit stops (driverId) aux resultats (code)."""
    drivers = fetch(f"{year}/drivers", limit=100)["DriverTable"]["Drivers"]
    return {d["driverId"]: (d.get("code") or d["driverId"][:3].upper()) for d in drivers}


def main() -> None:
    args = parse_args()
    years = args.years or DEFAULT_YEARS

    DATA_DIR.mkdir(exist_ok=True)
    all_results, all_pits = [], []

    for year in years:
        logger.info("Saison %s : recuperation du calendrier...", year)
        schedule = get_schedule(year)
        code_by_id = driver_code_map(year)
        rounds = args.rounds or sorted(schedule)

        for rnd in rounds:
            gp_name = schedule.get(rnd)
            if gp_name is None:
                continue
            try:
                res = get_race_results(year, rnd, gp_name)
                pits = get_pit_stops(year, rnd, gp_name, code_by_id)
                all_results.extend(res)
                all_pits.extend(pits)
                logger.info("  %s #%s %-28s -> %s resultats | %s pit stops",
                            year, rnd, gp_name, len(res), len(pits))
            except Exception as exc:
                logger.warning("  GP %s #%s ignore : %s", year, rnd, exc)

    if not all_results:
        logger.error("Aucune donnee recuperee. Verifie la connexion reseau.")
        raise SystemExit(1)

    df_results = pd.DataFrame(all_results)
    df_results["is_winner"] = df_results["position"] == 1
    df_results["is_points_finish"] = df_results["points"] > 0

    df_pits = pd.DataFrame(all_pits)

    df_results.to_parquet(DATA_DIR / "race_results.parquet", index=False)
    df_pits.to_parquet(DATA_DIR / "pit_stops.parquet", index=False)

    logger.info("Ecrit dans %s :", DATA_DIR)
    logger.info("  race_results.parquet : %s lignes", len(df_results))
    logger.info("  pit_stops.parquet    : %s lignes", len(df_pits))
    logger.info("Termine.")


if __name__ == "__main__":
    main()
