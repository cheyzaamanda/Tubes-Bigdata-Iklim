"""Extract tahap ETL: membaca sumber mentah tanpa cleaning/transformasi."""
from __future__ import annotations
import csv, json, shutil, time
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
from dotenv import load_dotenv
import os

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / '.env')
RAW = ROOT / os.getenv('RAW_DATA_DIR', 'data/raw')
LOG = ROOT / 'logs' / 'etl_extract_log.csv'


def _log(source: str, fmt: str, rows: int, cols: int, size_bytes: int, duration: float, status: str, message: str = '') -> None:
    LOG.parent.mkdir(parents=True, exist_ok=True)
    fields = ['timestamp','pipeline','stage','source','format','rows','cols','size_mb','duration_s','status','message']
    exists = LOG.exists()
    with LOG.open('a', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=fields)
        if not exists: w.writeheader()
        w.writerow({'timestamp': datetime.now(timezone.utc).isoformat(), 'pipeline':'ETL','stage':'extract',
                    'source':source,'format':fmt,'rows':rows,'cols':cols,'size_mb':round(size_bytes/1_000_000,3),
                    'duration_s':round(duration,3),'status':status,'message':message})


def _extract_csv(source_path: Path, source_name: str, raw_dir: Path) -> pd.DataFrame:
    start = time.perf_counter()
    try:
        if not source_path.exists():
            raise FileNotFoundError(f'File sumber tidak ditemukan: {source_path}. Letakkan file sesuai README.')
        archive = raw_dir / 'etl_extract' / datetime.now().strftime('%Y-%m-%d') / source_path.name
        archive.parent.mkdir(parents=True, exist_ok=True)
        # Simpan byte asli; tidak ada cleaning/rename/cast/drop pada tahap extract.
        shutil.copy2(source_path, archive)
        df = pd.read_csv(archive, dtype=str, keep_default_na=False, encoding='utf-8-sig')
        _log(source_name, 'CSV', len(df), len(df.columns), archive.stat().st_size,
             time.perf_counter()-start, 'SUCCESS', f'Raw snapshot: {archive.relative_to(ROOT)}')
        return df
    except Exception as exc:
        _log(source_name, 'CSV', 0, 0, 0, time.perf_counter()-start, 'FAILED', str(exc))
        raise


def extract_etl_source1(src_path: str | Path | None = None, raw_dir: str | Path | None = None) -> pd.DataFrame:
    """Sumber pertama: observasi iklim harian BMKG/Kaggle (climate_data.csv)."""
    path = Path(src_path) if src_path else ROOT / os.getenv('CLIMATE_CSV_SOURCE','data/raw/climate_data.csv')
    return _extract_csv(path, 'bmkg_climate_csv', Path(raw_dir) if raw_dir else RAW)


def extract_etl_source2(src_path: str | Path | None = None, raw_dir: str | Path | None = None) -> pd.DataFrame:
    """Sumber kedua: metadata stasiun BMKG/Kaggle (station_detail.csv)."""
    path = Path(src_path) if src_path else ROOT / os.getenv('STATION_CSV_SOURCE','data/raw/station_detail.csv')
    return _extract_csv(path, 'bmkg_station_csv', Path(raw_dir) if raw_dir else RAW)


def extract_local_json_sources() -> tuple[list[dict], list[dict]]:
    """Membaca snapshot JSON API Open-Meteo dan EMSIFA yang sudah disediakan di repo."""
    candidates = [
        (list(RAW.glob('open_meteo_api/*/station_elevation_raw.json')), 'open_meteo_elevation_json'),
        (list(RAW.glob('emsifa_api/*/provinces_raw.json')), 'emsifa_provinces_json'),
    ]
    outputs = []
    for paths, name in candidates:
        start = time.perf_counter()
        if not paths:
            _log(name, 'JSON', 0, 0, 0, time.perf_counter()-start, 'FAILED', 'Snapshot JSON tidak ditemukan')
            outputs.append([]); continue
        path = sorted(paths)[-1]
        data = json.loads(path.read_text(encoding='utf-8'))
        rows = data if isinstance(data, list) else [data]
        cols = len(rows[0]) if rows and isinstance(rows[0], dict) else 1
        _log(name, 'JSON', len(rows), cols, path.stat().st_size, time.perf_counter()-start,
             'SUCCESS', f'Raw JSON snapshot: {path.relative_to(ROOT)}')
        outputs.append(rows)
    return outputs[0], outputs[1]
