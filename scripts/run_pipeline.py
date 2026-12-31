#!/usr/bin/env python3
"""
Pipeline Otomatisasi Harian Data Cuaca & Polusi Udara (PM2.5) BMKG.

Sumber Data Resmi:
- Prakiraan Cuaca: https://www.bmkg.go.id/publik/cuaca/<adm4>
- Kualitas Udara PM2.5: https://www.bmkg.go.id/publik/pm25

Atribusi: Badan Meteorologi, Klimatologi, dan Geofisika (BMKG).
"""

from __future__ import annotations

import argparse
import collections
import csv
import datetime as dt
import json
import logging
import os
import statistics
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

CUACA_URL_TEMPLATE = "https://www.bmkg.go.id/publik/cuaca/{adm4}"
PM25_URL = "https://www.bmkg.go.id/publik/pm25"
USER_AGENT = "BMKG-Daily-CSV-Pipeline/1.0 (+https://github.com/infoBMKG)"

CSV_COLUMNS = [
    "date",
    "kode_kota",
    "kota",
    "kode_kecamatan",
    "kecamatan",
    "kode_kelurahan",
    "kelurahan",
    "kategori",
    "variabel",
    "agregasi",
    "nilai",
    "satuan",
    "source_granularity",
    "station_name",
    "fetched_at_utc",
]

NUMERIC_WEATHER_VARS = [
    ("t", "°C"),
    ("hu", "%"),
    ("ws", "km/jam"),
    ("tcc", "%"),
    ("vs", "m"),
]

OPTIONAL_RAIN_KEYS = [
    ("tp", "mm"),
    ("rain", "mm"),
    ("curah_hujan", "mm"),
]

CATEGORICAL_WEATHER_VARS = [
    ("weather_desc", ""),
    ("wd", ""),
]


def setup_logger(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("bmkg_pipeline")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%dT%H:%M:%SZ")
    fmt.converter = time.gmtime

    fh = logging.FileHandler(log_path, mode="a", encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(sh)
    return logger


def load_and_validate_master(master_path: Path) -> list[dict[str, str]]:
    if not master_path.exists():
        raise FileNotFoundError(f"Master wilayah tidak ditemukan: {master_path}")

    required = [
        "kode_kota",
        "nama_kota",
        "kode_kecamatan",
        "nama_kecamatan",
        "kode_kelurahan",
        "nama_kelurahan",
    ]
    rows: list[dict[str, str]] = []
    seen_kel: set[str] = set()
    kec_names: dict[str, str] = {}

    with master_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames is None or any(col not in reader.fieldnames for col in required):
            raise ValueError(f"Header CSV master tidak lengkap. Wajib ada: {required}")

        for idx, row in enumerate(reader, start=2):
            cleaned = {k: (row.get(k) or "").strip() for k in required}
            for col in required:
                if not cleaned[col]:
                    raise ValueError(f"Baris {idx}: kolom '{col}' kosong di {master_path}")

            kel = cleaned["kode_kelurahan"]
            kec = cleaned["kode_kecamatan"]
            kota = cleaned["kode_kota"]

            if not kel.startswith(f"{kec}."):
                raise ValueError(f"Baris {idx}: kode_kelurahan '{kel}' tidak cocok dengan kode_kecamatan '{kec}'")
            if not kec.startswith(f"{kota}."):
                raise ValueError(f"Baris {idx}: kode_kecamatan '{kec}' tidak cocok dengan kode_kota '{kota}'")
            if kel in seen_kel:
                raise ValueError(f"Baris {idx}: duplikat kode_kelurahan '{kel}'")
            seen_kel.add(kel)

            if kec in kec_names and kec_names[kec] != cleaned["nama_kecamatan"]:
                raise ValueError(
                    f"Baris {idx}: nama_kecamatan tidak konsisten untuk {kec}: "
                    f"'{kec_names[kec]}' vs '{cleaned['nama_kecamatan']}'"
                )
            kec_names[kec] = cleaned["nama_kecamatan"]
            rows.append(cleaned)

    if not rows:
        raise ValueError("Master wilayah kosong.")
    return rows


def load_station_config(config_path: Path) -> dict[str, Any]:
    with config_path.open("r", encoding="utf-8") as f:
        return json.load(f)["cities"]


def fetch_json_with_retry(
    url: str,
    timeout: float,
    max_retries: int,
    logger: logging.Logger,
) -> Any:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
        },
    )
    backoff = 2.0
    last_error: Exception | None = None

    for attempt in range(1, max_retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw)
        except urllib.error.HTTPError as e:
            last_error = e
            retryable = e.code == 429 or 500 <= e.code < 600
            if not retryable or attempt == max_retries:
                raise
            retry_after = e.headers.get("Retry-After")
            wait_s = float(retry_after) if retry_after and retry_after.isdigit() else backoff
            logger.warning(
                "HTTP %s untuk %s (percobaan %d/%d). Menunggu %.1fs...",
                e.code,
                url,
                attempt,
                max_retries,
                wait_s,
            )
            time.sleep(wait_s)
            backoff *= 2
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
            last_error = e
            if attempt == max_retries:
                raise
            logger.warning(
                "Error jaringan/JSON untuk %s (%s) (percobaan %d/%d). Menunggu %.1fs...",
                url,
                e,
                attempt,
                max_retries,
                backoff,
            )
            time.sleep(backoff)
            backoff *= 2

    raise RuntimeError(f"Gagal mengambil {url}: {last_error}")


def load_checkpoint(checkpoint_path: Path) -> dict[str, Any]:
    if checkpoint_path.exists():
        with checkpoint_path.open("r", encoding="utf-8") as f:
            return json.load(f)
    return {"completed_adm4": {}, "pm25_fetched_at_utc": None}


def save_checkpoint(checkpoint_path: Path, data: dict[str, Any]) -> None:
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = checkpoint_path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    tmp.replace(checkpoint_path)


def extract_weather_slots(payload: dict[str, Any], target_local_date: str) -> list[dict[str, Any]]:
    slots: list[dict[str, Any]] = []
    data_list = payload.get("data") or []
    if not data_list or not isinstance(data_list, list):
        return slots

    cuaca_groups = data_list[0].get("cuaca") or []
    for day_group in cuaca_groups:
        if not isinstance(day_group, list):
            continue
        for item in day_group:
            if not isinstance(item, dict):
                continue
            local_dt = str(item.get("local_datetime") or "")
            if local_dt.startswith(target_local_date):
                slots.append(item)
    return slots


def compute_mode(values: list[str]) -> str:
    if not values:
        return ""
    counts = collections.Counter(values)
    max_freq = max(counts.values())
    # Pertahankan urutan kemunculan pertama saat seri agar deterministik
    for v in values:
        if counts[v] == max_freq:
            return v
    return ""


def format_number(val: float) -> str:
    rounded = round(val, 2)
    if rounded.is_integer():
        return str(int(rounded))
    return f"{rounded:.2f}".rstrip("0").rstrip(".")


def build_weather_rows(
    wilayah: dict[str, str],
    target_date: str,
    slots: list[dict[str, Any]],
    fetched_at_utc: str,
) -> list[dict[str, str]]:
    out: list[dict[str, str]] = []
    base = {
        "date": target_date,
        "kode_kota": wilayah["kode_kota"],
        "kota": wilayah["nama_kota"],
        "kode_kecamatan": wilayah["kode_kecamatan"],
        "kecamatan": wilayah["nama_kecamatan"],
        "kode_kelurahan": wilayah["kode_kelurahan"],
        "kelurahan": wilayah["nama_kelurahan"],
        "kategori": "cuaca",
        "source_granularity": "kelurahan",
        "station_name": "",
        "fetched_at_utc": fetched_at_utc,
    }

    numeric_specs = list(NUMERIC_WEATHER_VARS)
    for rain_key, rain_unit in OPTIONAL_RAIN_KEYS:
        if any(s.get(rain_key) is not None for s in slots):
            numeric_specs.append((rain_key, rain_unit))

    for var_name, unit in numeric_specs:
        nums: list[float] = []
        for s in slots:
            raw_val = s.get(var_name)
            if raw_val is None or raw_val == "":
                continue
            try:
                nums.append(float(raw_val))
            except (TypeError, ValueError):
                continue

        if nums:
            agg_values = {
                "mean": format_number(statistics.fmean(nums)),
                "min": format_number(min(nums)),
                "max": format_number(max(nums)),
            }
        else:
            agg_values = {"mean": "", "min": "", "max": ""}

        for agg_name, val_str in agg_values.items():
            row = dict(base)
            row["variabel"] = var_name
            row["agregasi"] = agg_name
            row["nilai"] = val_str
            row["satuan"] = unit
            out.append(row)

    for var_name, unit in CATEGORICAL_WEATHER_VARS:
        vals = [str(s.get(var_name)).strip() for s in slots if s.get(var_name) not in (None, "")]
        row = dict(base)
        row["variabel"] = var_name
        row["agregasi"] = "mode"
        row["nilai"] = compute_mode(vals)
        row["satuan"] = unit
        out.append(row)

    return out


def match_pm25_station(
    stations: list[dict[str, Any]],
    aliases: list[str],
) -> dict[str, Any] | None:
    if not aliases or not stations:
        return None
    alias_lower = [a.strip().lower() for a in aliases if a.strip()]
    for st in stations:
        loc = str(st.get("location") or "").strip().lower()
        if loc in alias_lower:
            return st
    for st in stations:
        loc = str(st.get("location") or "").strip().lower()
        if any(a in loc for a in alias_lower):
            return st
    return None


def build_pm25_rows(
    wilayah: dict[str, str],
    target_date: str,
    station: dict[str, Any] | None,
    fetched_at_utc: str,
) -> list[dict[str, str]]:
    station_name = str(station.get("location") or "").strip() if station else ""
    pm25_raw = station.get("pm25") if station else None
    cat_raw = station.get("category") if station else None

    pm25_val = ""
    if pm25_raw is not None and pm25_raw != "":
        try:
            pm25_val = format_number(float(pm25_raw))
        except (TypeError, ValueError):
            pm25_val = ""

    cat_val = str(cat_raw).strip() if cat_raw not in (None, "") else ""

    base = {
        "date": target_date,
        "kode_kota": wilayah["kode_kota"],
        "kota": wilayah["nama_kota"],
        "kode_kecamatan": wilayah["kode_kecamatan"],
        "kecamatan": wilayah["nama_kecamatan"],
        "kode_kelurahan": wilayah["kode_kelurahan"],
        "kelurahan": wilayah["nama_kelurahan"],
        "kategori": "polusi_udara",
        "source_granularity": "station",
        "station_name": station_name,
        "fetched_at_utc": fetched_at_utc,
    }

    row_pm25 = dict(base)
    row_pm25.update(
        {
            "variabel": "pm25",
            "agregasi": "latest",
            "nilai": pm25_val,
            "satuan": "µg/m³",
        }
    )

    row_cat = dict(base)
    row_cat.update(
        {
            "variabel": "pm25_category",
            "agregasi": "latest",
            "nilai": cat_val,
            "satuan": "",
        }
    )

    return [row_pm25, row_cat]


def write_csv_atomic(path: Path, rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    tmp.replace(path)


def upsert_master_csv(master_csv: Path, new_rows: list[dict[str, str]]) -> int:
    replace_dates = {r["date"] for r in new_rows}
    kept_rows: list[dict[str, str]] = []
    if master_csv.exists():
        with master_csv.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for r in reader:
                if (r.get("date") or "").strip() not in replace_dates:
                    kept_rows.append({col: r.get(col, "") for col in CSV_COLUMNS})

    combined = kept_rows + new_rows
    combined.sort(
        key=lambda r: (
            r["date"],
            r["kode_kota"],
            r["kode_kecamatan"],
            r["kode_kelurahan"],
            r["kategori"],
            r["variabel"],
            r["agregasi"],
        )
    )
    write_csv_atomic(master_csv, combined)
    return len(combined)


def select_dry_run_subset(master_rows: list[dict[str, str]]) -> list[dict[str, str]]:
    seen_kota: set[str] = set()
    subset: list[dict[str, str]] = []
    for r in master_rows:
        if r["kode_kota"] not in seen_kota:
            seen_kota.add(r["kode_kota"])
            subset.append(r)
    return subset


def main() -> int:
    parser = argparse.ArgumentParser(description="Pipeline harian data cuaca & PM2.5 BMKG.")
    parser.add_argument(
        "--date",
        default=None,
        help="Tanggal target YYYY-MM-DD (default: hari ini waktu WIB / Asia/Jakarta).",
    )
    parser.add_argument(
        "--delay-seconds",
        type=float,
        default=1.35,
        help="Jeda antar request API BMKG dalam detik (default: 1.35s ≈ 44 req/menit).",
    )
    parser.add_argument("--timeout", type=float, default=20.0, help="HTTP timeout per request (detik).")
    parser.add_argument("--max-retries", type=int, default=4, help="Jumlah percobaan ulang saat 429/5xx.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Mode uji coba: hanya proses 1 kelurahan per kota target (6 kelurahan) dan tulis ke data/csv/dry_run/.",
    )
    parser.add_argument(
        "--force-refresh",
        action="store_true",
        help="Abaikan checkpoint/arsip mentah hari ini dan unduh ulang dari API BMKG.",
    )
    parser.add_argument(
        "--fail-threshold-pct",
        type=float,
        default=10.0,
        help="Exit non-zero jika persentase kelurahan gagal melebihi ambang ini (default: 10%%).",
    )
    args = parser.parse_args()

    root_dir = Path(__file__).resolve().parent.parent
    wib_now = dt.datetime.now(ZoneInfo("Asia/Jakarta"))
    run_date = args.date or wib_now.strftime("%Y-%m-%d")

    log_suffix = "_dry_run" if args.dry_run else ""
    log_path = root_dir / "logs" / f"run_{run_date}{log_suffix}.log"
    logger = setup_logger(log_path)

    start_ts = time.monotonic()
    logger.info("=== Mulai BMKG Daily Pipeline | date=%s | dry_run=%s ===", run_date, args.dry_run)

    master_path = root_dir / "config" / "master_wilayah_adm4.csv"
    station_cfg_path = root_dir / "config" / "pm25_station_map.json"

    master_rows = load_and_validate_master(master_path)
    station_cfg = load_station_config(station_cfg_path)
    target_rows = select_dry_run_subset(master_rows) if args.dry_run else master_rows

    logger.info(
        "Master wilayah tervalidasi: %d total kelurahan. Target eksekusi: %d kelurahan.",
        len(master_rows),
        len(target_rows),
    )

    raw_day_dir = root_dir / "data" / "raw" / run_date
    raw_cuaca_dir = raw_day_dir / "cuaca"
    raw_cuaca_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_path = raw_day_dir / "_checkpoint.json"
    checkpoint = (
        {"completed_adm4": {}, "pm25_fetched_at_utc": None}
        if args.force_refresh
        else load_checkpoint(checkpoint_path)
    )

    # 1. Unduh PM2.5 (1 endpoint untuk seluruh stasiun Indonesia)
    pm25_raw_path = raw_day_dir / "pm25.json"
    pm25_stations: list[dict[str, Any]] = []
    pm25_fetched_at = checkpoint.get("pm25_fetched_at_utc") or dt.datetime.now(dt.timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    if pm25_raw_path.exists() and not args.force_refresh:
        with pm25_raw_path.open("r", encoding="utf-8") as f:
            pm25_stations = json.load(f)
        logger.info("PM2.5 dimuat dari arsip harian (%d stasiun).", len(pm25_stations))
    else:
        try:
            pm25_stations = fetch_json_with_retry(PM25_URL, args.timeout, args.max_retries, logger)
            pm25_fetched_at = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            with pm25_raw_path.open("w", encoding="utf-8") as f:
                json.dump(pm25_stations, f, ensure_ascii=False, indent=2)
            checkpoint["pm25_fetched_at_utc"] = pm25_fetched_at
            save_checkpoint(checkpoint_path, checkpoint)
            logger.info("PM2.5 berhasil diunduh: %d stasiun aktif di BMKG.", len(pm25_stations))
        except Exception as e:
            logger.error("Gagal mengunduh data PM2.5: %s", e)

    # Pemetaan stasiun PM2.5 per kota target
    city_station_match: dict[str, dict[str, Any] | None] = {}
    for kode_kota, cfg in station_cfg.items():
        matched = match_pm25_station(pm25_stations, cfg.get("station_aliases", []))
        city_station_match[kode_kota] = matched
        if matched:
            note_str = f" ({cfg['station_note']})" if cfg.get("station_note") else ""
            logger.info(
                "PM2.5 %s (%s): stasiun aktif '%s'%s | nilai=%s µg/m³ | kategori=%s | waktu=%s",
                kode_kota,
                cfg["nama_kota"],
                matched.get("location"),
                note_str,
                matched.get("pm25"),
                matched.get("category"),
                matched.get("time"),
            )
        else:
            logger.info(
                "PM2.5 %s (%s): tidak ada stasiun BMKG aktif -> nilai diisi NULL/kosong.",
                kode_kota,
                cfg["nama_kota"],
            )

    # 2. Unduh & agregasi cuaca per kelurahan (dengan rate-limit + checkpoint/resume)
    daily_csv_rows: list[dict[str, str]] = []
    success_count = 0
    resumed_count = 0
    fail_count = 0
    failed_adm4: list[str] = []

    for idx, wilayah in enumerate(target_rows, start=1):
        adm4 = wilayah["kode_kelurahan"]
        kode_kota = wilayah["kode_kota"]
        tz_name = station_cfg.get(kode_kota, {}).get("timezone", "Asia/Jakarta")
        local_date = args.date or dt.datetime.now(ZoneInfo(tz_name)).strftime("%Y-%m-%d")

        raw_file = raw_cuaca_dir / f"{adm4}.json"
        payload: dict[str, Any] | None = None
        fetched_at_utc = checkpoint.get("completed_adm4", {}).get(adm4)

        if raw_file.exists() and fetched_at_utc and not args.force_refresh:
            with raw_file.open("r", encoding="utf-8") as f:
                payload = json.load(f)
            resumed_count += 1
        else:
            url = CUACA_URL_TEMPLATE.format(adm4=adm4)
            try:
                payload = fetch_json_with_retry(url, args.timeout, args.max_retries, logger)
                fetched_at_utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                with raw_file.open("w", encoding="utf-8") as f:
                    json.dump(payload, f, ensure_ascii=False)
                checkpoint.setdefault("completed_adm4", {})[adm4] = fetched_at_utc
                if idx % 10 == 0 or idx == len(target_rows):
                    save_checkpoint(checkpoint_path, checkpoint)
            except Exception as e:
                fail_count += 1
                failed_adm4.append(adm4)
                logger.error("Gagal mengunduh cuaca [%s] (%s): %s", adm4, wilayah["nama_kelurahan"], e)
            if idx < len(target_rows):
                time.sleep(args.delay_seconds)

        if payload is not None and fetched_at_utc:
            slots = extract_weather_slots(payload, local_date)
            daily_csv_rows.extend(build_weather_rows(wilayah, local_date, slots, fetched_at_utc))
            success_count += 1

        # Tambahkan baris PM2.5 untuk kelurahan ini (NULL jika kota tidak punya stasiun aktif)
        daily_csv_rows.extend(
            build_pm25_rows(wilayah, local_date, city_station_match.get(kode_kota), pm25_fetched_at)
        )

    save_checkpoint(checkpoint_path, checkpoint)

    # 3. Tulis CSV idempotent
    if args.dry_run:
        out_dir = root_dir / "data" / "csv" / "dry_run"
        daily_csv_path = out_dir / f"rekap_{run_date}.csv"
        master_csv_path = out_dir / "rekap_harian_master.csv"
    else:
        daily_csv_path = root_dir / "data" / "csv" / "harian" / f"rekap_{run_date}.csv"
        master_csv_path = root_dir / "data" / "csv" / "rekap_harian_master.csv"

    daily_csv_rows.sort(
        key=lambda r: (
            r["date"],
            r["kode_kota"],
            r["kode_kecamatan"],
            r["kode_kelurahan"],
            r["kategori"],
            r["variabel"],
            r["agregasi"],
        )
    )
    write_csv_atomic(daily_csv_path, daily_csv_rows)
    total_master_rows = upsert_master_csv(master_csv_path, daily_csv_rows)

    elapsed = time.monotonic() - start_ts
    fail_pct = (fail_count / len(target_rows)) * 100.0 if target_rows else 0.0

    logger.info(
        "=== Selesai | sukses=%d (resume=%d) | gagal=%d (%.2f%%) | baris_harian=%d | total_master=%d | durasi=%.1fs ===",
        success_count,
        resumed_count,
        fail_count,
        fail_pct,
        len(daily_csv_rows),
        total_master_rows,
        elapsed,
    )
    if failed_adm4:
        logger.warning("Daftar ADM4 gagal: %s", ", ".join(failed_adm4))

    if fail_pct > args.fail_threshold_pct:
        logger.error(
            "Persentase gagal (%.2f%%) melebihi ambang batas (%.2f%%). Mengembalikan exit code 1.",
            fail_pct,
            args.fail_threshold_pct,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
