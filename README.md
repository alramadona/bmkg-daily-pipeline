# BMKG Daily Weather & PM2.5 Pipeline

Pipeline otomatisasi harian (GitHub Actions) untuk mengunduh, memproses, dan merekap data **prakiraan cuaca** (`adm4`) dan **polusi udara PM2.5** dari API terbuka resmi BMKG ke dalam CSV terstruktur (*long/tidy* & idempotent) untuk 5 kota target:

| Kode ADM2 | Kota | Zona Waktu | Jumlah Kecamatan | Jumlah Kelurahan | Stasiun PM2.5 BMKG |
| :--- | :--- | :---: | :---: | :---: | :--- |
| `33.74` | Kota Semarang | WIB (`Asia/Jakarta`) | 16 | 177 | `Semarang` |
| `31.73` | Kota Administrasi Jakarta Barat | WIB (`Asia/Jakarta`) | 8 | 56 | `Kemayoran`* |
| `32.73` | Kota Bandung | WIB (`Asia/Jakarta`) | 30 | 151 | Tidak ada (`NULL`) |
| `64.74` | Kota Bontang | WITA (`Asia/Makassar`) | 3 | 15 | Tidak ada (`NULL`) |
| `53.71` | Kota Kupang | WITA (`Asia/Makassar`) | 6 | 51 | Tidak ada (`NULL`) |

> \*Tidak ada stasiun pemantau PM2.5 BMKG di dalam wilayah ADM2 `31.73` (Kota Administrasi Jakarta Barat). Efektif mulai **1 Januari 2027**, data PM2.5 untuk seluruh 56 kelurahan di Jakarta Barat dipetakan ke stasiun BMKG aktif terdekat di DKI Jakarta, yaitu **`Kemayoran`** (Jakarta Pusat), dengan `source_granularity=station` dan `station_name=Kemayoran`. Konfigurasi ini dapat diubah kapan saja di `config/pm25_station_map.json`.

## Sumber Data & Atribusi
**Sumber Data: Badan Meteorologi, Klimatologi, dan Geofisika (BMKG)**
- Prakiraan Cuaca: `https://www.bmkg.go.id/publik/cuaca/<adm4>` (referensi: `infoBMKG/data-cuaca`)
- Kualitas Udara PM2.5: `https://www.bmkg.go.id/publik/pm25` (referensi: `infoBMKG/data-pm25`)

## Struktur Direktori
- `config/master_wilayah_adm4.csv` — Master 450 kelurahan (Kota → Kecamatan → Kelurahan) tervalidasi.
- `config/pm25_station_map.json` — Konfigurasi zona waktu & pemetaan stasiun PM2.5 per kota.
- `scripts/run_pipeline.py` — Skrip Python 3 (stdlib only, tanpa dependensi eksternal) dengan *rate limiting* (`1.35s`/request), *exponential backoff* (HTTP 429/5xx), *checkpoint/resume*, agregasi zona waktu lokal, dan output CSV idempotent.
- `.github/workflows/bmkg_daily_pipeline.yml` — Jadwal otomatis harian pukul **06:23 WIB (`23:23 UTC`)** + notifikasi email saat gagal.
- `data/raw/YYYY-MM-DD/` — Arsip JSON mentah harian & `_checkpoint.json`.
- `data/csv/rekap_harian_master.csv` — Master CSV *long/tidy* lintas hari.
- `data/csv/harian/rekap_YYYY-MM-DD.csv` — Salinan CSV khusus tanggal berjalan.
- `logs/run_YYYY-MM-DD.log` — Ringkasan eksekusi harian.

## Cara Aktivasi di GitHub Actions
1. Buat repositori baru di GitHub (disarankan **Public** agar kuota GitHub Actions gratis tidak terbatas, atau **Private** dengan kuota gratis 2.000 menit/bulan).
2. Push folder proyek ini ke branch `main`:
   ```bash
   git init
   git add .
   git commit -m "feat: initial BMKG daily pipeline"
   git branch -M main
   git remote add origin https://github.com/<USERNAME>/<REPO>.git
   git push -u origin main
   ```
3. Uji coba manual di tab **Actions** → pilih **BMKG Daily Weather & PM2.5 Pipeline** → **Run workflow** (centang `dry_run: true` terlebih dahulu, lalu jalankan penuh dengan `dry_run: false`).
4. **Notifikasi Email Jika Gagal:**
   - **Cara termudah (bawaan GitHub):** Aktifkan di **GitHub Settings → Notifications → Actions → Send notifications for failed workflows only (Email)**.
   - **Opsional (SMTP kustom):** Tambahkan Repository Secrets berikut di **Settings → Secrets and variables → Actions**:
     - `SMTP_SERVER` (misal `smtp.gmail.com`)
     - `SMTP_PORT` (`587`)
     - `SMTP_USERNAME` (alamat email pengirim)
     - `SMTP_PASSWORD` (App Password)
     - `ALERT_EMAIL_TO` (alamat email penerima notifikasi)
