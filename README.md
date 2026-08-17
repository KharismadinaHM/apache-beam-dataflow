# prod-df-v11.py — CDC Bronze Store Pipeline (PB & MB)

Pipeline **Apache Beam (Dataflow Runner)** yang membaca event CDC (Change Data Capture) dari beberapa subscription Pub/Sub (`pb-*` dan `mb-*`), membersihkan/menormalisasi data, melakukan deduplikasi stateful, lalu menulis hasilnya ke BigQuery menggunakan **Storage Write API**. Record yang gagal diparsing dicatat ke tabel `error_logs`.

## Ringkasan Alur Pipeline

```
Pub/Sub Subscription (pb-*/mb-*)
        │
        ▼
1. NativeCDCPrepareFn   → normalisasi cdc_change_type, cdc_sequence_number, KodeToko, timestamp
        │  (parsing gagal → parsing_error → error_logs)
        ▼
2. MakeDedupKeyFn       → bikin key dedup dari primary key per tabel
        ▼
3. StatefulDedupFn      → simpan sequence number terbaik per key (state TTL 7 hari), buang record stale
        ▼
4. FixTypesFn           → cast tipe data sesuai schema BigQuery, buang kolom sampah (TRASH_COLS)
        ▼
5. WriteToBigQuery      → STORAGE_WRITE_API, WRITE_APPEND, CREATE_NEVER
```

Setiap tabel di `TABLE_PRIMARY_KEYS` diproses untuk dua sumber (`pb` = PB dataset, `mb` = MB dataset), sehingga pipeline membentuk banyak percabangan paralel dalam satu job (`prod-bronze-store-pb-mb`).

## Komponen Utama

| Komponen | Fungsi |
|---|---|
| `CONFIGURATION` | Project, dataset BigQuery (PB/MB), region, bucket staging, TTL state (7 hari), skema tabel error log |
| `TABLE_PRIMARY_KEYS` | Daftar primary key per tabel, dipakai untuk dedup key |
| `TRASH_COLS` | Kolom yang dibuang sebelum penulisan (mis. `audit_id`, `retry_count`, `is_synced`, dll) |
| `TABLE_SCHEMA_MAPPING` | Diimpor dari `table_schema_mapping.py` (wajib ada di direktori yang sama); berisi definisi skema tiap tabel. Jika file tidak ada, pipeline tetap start tapi schema kosong dan error dicatat |
| `CDCLogger` | Logger JSON terstruktur; level `INFO` di-sample 1% (`INFO_SAMPLE_RATE`), `WARNING`/`ERROR` selalu dicatat |
| Beam Metrics (`cdc_v2` namespace) | Counter: `records_upserted`, `records_deleted`, `parse_errors`, `type_cast_warnings`, `stale_records_dropped`, `state_expired`, `sequence_fallback` |
| `schema_str_to_beam()` | Konversi string schema BigQuery (`kolom:TIPE,...`) ke format Beam, dengan mapping tipe BQ → tipe Beam (`BQ_TO_BEAM_TYPE`) |
| `_normalize_datetime_str()` | Menormalkan format datetime tak standar (separator `.` pada jam → `:`, spasi → `T`, buang offset timezone) |

## DoFn / Transform

1. **`NativeCDCPrepareFn`**
   - Decode JSON dari payload Pub/Sub.
   - Menentukan `cdc_change_type` (`UPSERT`/`DELETE`) dari field `operation`/`is_deleted` jika belum ada.
   - Menentukan `cdc_sequence_number` dari `operation_time`/`tglUpload` (fallback ke waktu server + counter `sequence_fallback` jika tidak ada).
   - Menormalkan nama kolom `KodeToko` (menangani variasi `kodetoko`/`kode_toko`) dan memastikan tipe integer.
   - Menambahkan `TipeToko` (PB/MB) dan `bq_ingestion_time`.
   - Record gagal parse → output ke tag `parsing_error` (bukan main output) dan dihitung sebagai `parse_errors`.

2. **`MakeDedupKeyFn`**
   - Membentuk key `"{table_name}|{pk1}|{pk2}..."` berdasarkan `TABLE_PRIMARY_KEYS`.

3. **`StatefulDedupFn`**
   - Stateful DoFn dengan `ReadModifyWriteStateSpec` menyimpan `best_seq` per key.
   - Record hanya diteruskan jika `cdc_sequence_number` lebih besar dari yang tersimpan (sequence terbesar menang).
   - Ada timer `EXPIRY_TIMER` (real-time, `STATE_TTL` = 7 hari) yang membersihkan state agar tidak menumpuk selamanya.

4. **`FixTypesFn`**
   - Membuang `TRASH_COLS`.
   - Cast tiap kolom sesuai tipe di schema (`INTEGER`, `FLOAT`, `BOOLEAN`, `DATE`, `DATETIME`/`TIMESTAMP`, default `STRING`).
   - Nilai numerik divalidasi lewat `_safe_numeric()`/regex agar tidak memicu `NumberFormatException` di sisi BigQuery Storage Write API.
   - Kegagalan cast → nilai jadi `None` + log `type_cast_warning`.

5. **`run()`**
   - Membentuk daftar 20 subscription (10 tabel × 2 prefix `pb`/`mb`).
   - Konfigurasi `PipelineOptions`: streaming, DataflowRunner, autoscaling 1–4 worker `n2-standard-4`, `use_runner_v2`, streaming engine aktif.
   - Untuk tiap subscription: Read → CDC Prepare → dedup → fix types → Write ke BigQuery (tabel bronze sesuai `dataset.table`).
   - Semua `parsing_error` dari sisi `pb` dan `mb` masing-masing di-flatten dan ditulis ke `{PB_DATASET_ID}.error_logs` / `{MB_DATASET_ID}.error_logs`.

## Tabel yang Diproses

`Imen_Trans_Cekup_Service`, `Imen_Trans_Header`, `Imen_Trans_Questioner`, `Imen_Trans_Status_Hist`, `StokProdukToko`, `TransaksiTokoHeader`, `TransaksiTokoDetail`, `SMITransaksiTokoPerjenisMember`, `SMITransaksiOdometerMember`, `TransaksiReturSalesDetail`, `SMITblTransaksiPosisiProduk` — masing-masing untuk sumber `pb` dan `mb`.

## Dependensi

- `apache-beam[gcp]`
- File lokal **`table_schema_mapping.py`** yang mendefinisikan `TABLE_SCHEMA_MAPPING` (dict `{nama_tabel: "kolom1:TIPE,kolom2:TIPE,..."}`) — wajib ada di direktori yang sama saat deploy, jika tidak pipeline tetap jalan tapi tanpa skema (kolom akan default `STRING`/tanpa cast).

## Prasyarat GCP

- Project: `smi-dwh`, region: `asia-southeast2`.
- Bucket staging/temp: `gs://pb_pos_bronze_dataflow-staging-asia-southeast2`.
- Subscription Pub/Sub `pb-<table>-raw-sub-pull` dan `mb-<table>-raw-sub-pull` untuk tiap tabel harus sudah dibuat.
- Dataset BigQuery `stg_pb_bronze_store` dan `stg_mb_bronze_store`, beserta tabel tujuan (dibuat dengan `CREATE_NEVER`, jadi tabel **harus sudah ada** sebelumnya) dan tabel `error_logs` (dibuat otomatis via `CREATE_IF_NEEDED`).
- Service account dengan izin Pub/Sub subscriber, BigQuery Data Editor, dan Dataflow Worker.

## Menjalankan Pipeline

```bash
python prod-df-v11.py
```

Job akan berjalan sebagai streaming job di Dataflow dengan nama `prod-bronze-store-pb-mb`. Pastikan `table_schema_mapping.py` ikut di-deploy (misal lewat `--setup_file` atau disertakan dalam package) agar schema termuat dengan benar.

## Monitoring

Gunakan Cloud Monitoring/Logging dengan filter pada:
- Custom metrics namespace `cdc_v2` (upsert, delete, parse error, type cast warning, stale dropped, state expired, sequence fallback).
- Log terstruktur JSON dengan `event_type` seperti `CDC_PARSE_ERROR`, `CDC_SCHEMA_NOT_FOUND`, `CDC_TYPE_CAST_FAILED`, `CDC_DELETE_OPERATION`, `CDC_SEQUENCE_FALLBACK`, `CDC_PIPELINE_SUBSCRIPTION_INIT`.

## Catatan

- Log level `INFO` sengaja di-sample 1% untuk mengurangi biaya logging pada volume tinggi; `WARNING`/`ERROR` selalu tercatat penuh.
- Deduplikasi bersifat **per-key** dengan window state 7 hari — record dengan `cdc_sequence_number` lebih kecil/sama dari yang sudah diproses akan di-drop (dianggap stale/out-of-order).
- Nilai `DELETE` tetap ditulis sebagai baris ke BigQuery (bronze layer bersifat append-only/log CDC), bukan physical delete.
