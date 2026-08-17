import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms.userstate import ReadModifyWriteStateSpec, TimerSpec, on_timer
from apache_beam.transforms.timeutil import TimeDomain
from apache_beam.utils.timestamp import Timestamp
import json
import re
import logging
import datetime
import decimal
import time
import random

# ──────────────────────────────────────────────────────────────────────────────
# CONFIGURATION
# ──────────────────────────────────────────────────────────────────────────────
PROJECT_ID    = 'smi-dwh'
PB_DATASET_ID = 'stg_pb_bronze_store'
MB_DATASET_ID = 'stg_mb_bronze_store'
REGION        = 'asia-southeast2'
BUCKET_NAME   = 'gs://pb_pos_bronze_dataflow-staging-asia-southeast2'
STATE_TTL     = 604800  # 7 hari

ERROR_LOG_SCHEMA = (
    'table_name:STRING,error_type:STRING,'
    'failed_record_payload:STRING,error_message:STRING,processed_at:STRING'
)

TABLE_PRIMARY_KEYS = {
    'Imen_Trans_Cekup_Service'      : ['trans_id', 'KodeToko'],
    'Imen_Trans_Header'             : ['trans_id', 'trans_date', 'KodeToko'],
    'Imen_Trans_Questioner'         : ['no_pesanan', 'idgroupImage', 'KodeToko'],
    'Imen_Trans_Status_Hist'        : ['trans_id', 'trans_status_date', 'KodeToko'],
    'StokProdukToko'                : ['KodeToko', 'idProduk'],
    'TransaksiTokoHeader'           : ['KodeToko', 'nomorTransaksi'],
    'TransaksiTokoDetail'           : ['KodeToko', 'nomorTransaksi', 'nomorUrut', 'idProduk', 'statusProduk'],
    'SMITransaksiTokoPerjenisMember': ['KodeToko', 'NomorTransaksi', 'IdMember', 'IdJenisMember'],
    'SMITransaksiOdometerMember'    : ['KodeToko', 'nomorTransaksi'],
    'TransaksiReturSalesDetail'     : ['KodeToko', 'NomorTransaksiRetur', 'IdProduk'],
    'SMITblTransaksiPosisiProduk'   : ['KodeToko', 'nomorTransaksi']
}

TRASH_COLS = frozenset([
    'operation', 'audit_id', 'retry_count', 'last_retry_attempt',
    'synced_at', 'is_synced', 'StoreName', 'StoreRegion',
])

try:
    from table_schema_mapping import TABLE_SCHEMA_MAPPING
except ImportError:
    logging.error(json.dumps({
        "severity"     : "ERROR",
        "event_type"   : "CDC_STARTUP_ERROR",
        "error_message": "File table_schema_mapping.py tidak ditemukan!"
    }))
    TABLE_SCHEMA_MAPPING = {}

# ──────────────────────────────────────────────────────────────────────────────
# BEAM METRICS
# ──────────────────────────────────────────────────────────────────────────────
METRICS_NS        = 'cdc_v2'
_m_upserted       = beam.metrics.Metrics.counter(METRICS_NS, 'records_upserted')
_m_deleted        = beam.metrics.Metrics.counter(METRICS_NS, 'records_deleted')
_m_parse_errors   = beam.metrics.Metrics.counter(METRICS_NS, 'parse_errors')
_m_type_cast_warn = beam.metrics.Metrics.counter(METRICS_NS, 'type_cast_warnings')
_m_stale          = beam.metrics.Metrics.counter(METRICS_NS, 'stale_records_dropped')
_m_state_expired  = beam.metrics.Metrics.counter(METRICS_NS, 'state_expired')
_m_seq_fallback   = beam.metrics.Metrics.counter(METRICS_NS, 'sequence_fallback')

# ──────────────────────────────────────────────────────────────────────────────
# LOGGER (INFO sampled 1%, WARNING/ERROR 100%)
# ──────────────────────────────────────────────────────────────────────────────
INFO_SAMPLE_RATE = 0.01

class CDCLogger:
    PIPELINE_JOB = "cdc-native-storage-api-prod"
    _logger      = logging.getLogger("cdc.pipeline")

    @classmethod
    def _emit(cls, severity: str, event_type: str, **kwargs):
        if severity == "INFO" and random.random() > INFO_SAMPLE_RATE:
            return
        payload = {
            "severity"    : severity,
            "event_type"  : event_type,
            "pipeline_job": cls.PIPELINE_JOB,
            "logged_at"   : datetime.datetime.now(
                datetime.timezone(datetime.timedelta(hours=7))
            ).isoformat(),
        }
        payload.update({k: v for k, v in kwargs.items() if v is not None})
        line = json.dumps(payload, ensure_ascii=False, default=str)
        if severity == "ERROR":     cls._logger.error(line)
        elif severity == "WARNING": cls._logger.warning(line)
        else:                       cls._logger.info(line)

    @classmethod
    def parse_error(cls, table_name, prefix, error_message, raw_payload):
        cls._emit("ERROR", "CDC_PARSE_ERROR",
                  table_name=table_name, prefix=prefix,
                  error_message=error_message,
                  record_sample=raw_payload[:500] if raw_payload else None)

    @classmethod
    def schema_not_found(cls, table_name):
        cls._emit("ERROR", "CDC_SCHEMA_NOT_FOUND", table_name=table_name,
                  error_message=f"Schema '{table_name}' tidak ada di TABLE_SCHEMA_MAPPING")

    @classmethod
    def type_cast_warning(cls, table_name, column, dtype, original_value):
        _m_type_cast_warn.inc()
        cls._emit("WARNING", "CDC_TYPE_CAST_FAILED",
                  table_name=table_name, column=column,
                  target_type=dtype, original_value=str(original_value)[:100])

    @classmethod
    def delete_operation(cls, table_name, prefix, seq_number, record_id=None):
        cls._emit("WARNING", "CDC_DELETE_OPERATION",
                  table_name=table_name, prefix=prefix,
                  sequence_number=seq_number,
                  record_id=str(record_id) if record_id else None)

    @classmethod
    def missing_sequence_field(cls, table_name, prefix):
        _m_seq_fallback.inc()
        cls._emit("WARNING", "CDC_SEQUENCE_FALLBACK",
                  table_name=table_name, prefix=prefix,
                  note="operation_time tidak ditemukan, fallback ke server time")

    @classmethod
    def pipeline_start(cls, subscription, table_name, prefix):
        cls._emit("INFO", "CDC_PIPELINE_SUBSCRIPTION_INIT",
                  subscription=subscription, table_name=table_name, prefix=prefix)


# ──────────────────────────────────────────────────────────────────────────────
# SCHEMA HELPER
# ──────────────────────────────────────────────────────────────────────────────
BQ_TO_BEAM_TYPE = {
    'STRING'    : 'STRING',
    'INTEGER'   : 'INTEGER',
    'INT64'     : 'INTEGER',
    'FLOAT'     : 'FLOAT',
    'FLOAT64'   : 'FLOAT',
    'NUMERIC'   : 'FLOAT',      
    'BIGNUMERIC': 'FLOAT',      
    'BOOL'      : 'BOOLEAN',
    'BOOLEAN'   : 'BOOLEAN',
    'DATE'      : 'STRING',
    'DATETIME'  : 'STRING',
    'TIMESTAMP' : 'STRING',
    'BYTES'     : 'BYTES',
}

def schema_str_to_beam(schema_str: str) -> str:
    parts = []
    for part in schema_str.split(','):
        part = part.strip()
        if ':' not in part:
            continue
        col, dtype = part.split(':', 1)
        safe_type  = BQ_TO_BEAM_TYPE.get(dtype.strip().upper(), 'STRING')
        parts.append(f"{col.strip()}:{safe_type}")
    return ','.join(parts)


# ──────────────────────────────────────────────────────────────────────────────
# DATE / DATETIME NORMALIZER
# ──────────────────────────────────────────────────────────────────────────────
def _normalize_datetime_str(s: str) -> str:
    """
    Normalisasi format datetime yang tidak standar.
    Menangani kasus separator waktu menggunakan titik (.) sebagai ganti titik dua (:).
    Contoh:
      "2026-04-10 00.00.00"  → "2026-04-10T00:00:00"
      "2026-04-10T00.00.00"  → "2026-04-10T00:00:00"
      "2026-04-10 00:00:00"  → "2026-04-10T00:00:00"  (format normal, tetap aman)
    """
    s = s.strip()
    # Ganti separator tanggal-waktu (spasi → T)
    s = s.replace(' ', 'T')
    # Deteksi bagian waktu dengan titik (HH.MM atau HH.MM.SS)
    # Pattern: T diikuti dua digit, titik, dua digit
    s = re.sub(
        r'T(\d{2})\.(\d{2})(?:\.(\d{2}))?',
        lambda m: f"T{m.group(1)}:{m.group(2)}:{m.group(3) or '00'}",
        s
    )
    # Buang timezone offset jika ada (misal +07:00)
    s = re.sub(r'\+\d{2}:\d{2}$', '', s)
    return s


# ──────────────────────────────────────────────────────────────────────────────
# DoFn 1: CDC PREPARE
# ──────────────────────────────────────────────────────────────────────────────
class NativeCDCPrepareFn(beam.DoFn):
    def process(self, element, table_name, prefix):
        jakarta_tz       = datetime.timezone(datetime.timedelta(hours=7))
        current_time     = datetime.datetime.now(jakarta_tz)
        current_time_str = current_time.strftime('%Y-%m-%dT%H:%M:%S.%f')

        try:
            data = json.loads(element.decode('utf-8', 'ignore'))

            if data.get('cdc_change_type') is None:
                op         = str(data.get('operation', '')).upper().strip()
                is_deleted = data.get('is_deleted')

                if isinstance(is_deleted, bool):
                    is_del_bool = is_deleted
                elif isinstance(is_deleted, (int, float)):
                    is_del_bool = bool(is_deleted)
                elif isinstance(is_deleted, str):
                    is_del_bool = is_deleted.lower() in ('true', '1', 'yes')
                else:
                    is_del_bool = False

                data['cdc_change_type'] = 'DELETE' if (is_del_bool or op == 'DELETE') else 'UPSERT'

            if data.get('cdc_sequence_number') is None:
                op_time = data.get('operation_time') or data.get('tglUpload')
                if op_time:
                    seq_num = re.sub(r'\D', '', str(op_time))
                else:
                    CDCLogger.missing_sequence_field(table_name, prefix)
                    seq_num = current_time.strftime('%Y%m%d%H%M%S%f')
                data['cdc_sequence_number'] = seq_num

            seq_num = data['cdc_sequence_number']

            data['TipeToko']          = prefix.upper()
            data['bq_ingestion_time'] = current_time_str

            for k in [key for key in list(data.keys())
                      if key.lower() in ['kodetoko', 'kode_toko'] and key != 'KodeToko']:
                val = data.pop(k)
                if 'KodeToko' not in data:
                    try:    data['KodeToko'] = int(float(str(val)))
                    except: data['KodeToko'] = val
            if 'KodeToko' in data:
                try:    data['KodeToko'] = int(float(str(data['KodeToko'])))
                except: pass

            if data['cdc_change_type'] == 'DELETE':
                _m_deleted.inc()
                CDCLogger.delete_operation(
                    table_name=table_name, prefix=prefix,
                    seq_number=seq_num,
                    record_id=data.get('KodeToko') or data.get('id')
                )
            else:
                _m_upserted.inc()

            yield data

        except Exception as e:
            _m_parse_errors.inc()
            CDCLogger.parse_error(table_name=table_name, prefix=prefix,
                                  error_message=str(e), raw_payload=str(element))
            yield beam.pvalue.TaggedOutput('parsing_error', {
                'table_name'           : table_name,
                'error_type'           : 'Parsing_Error',
                'failed_record_payload': str(element)[:1000],
                'error_message'        : str(e),
                'processed_at'         : current_time_str,
            })


# ──────────────────────────────────────────────────────────────────────────────
# DoFn 2: MAKE DEDUP KEY
# ──────────────────────────────────────────────────────────────────────────────
class MakeDedupKeyFn(beam.DoFn):
    def process(self, element, table_name):
        pk_fields = TABLE_PRIMARY_KEYS.get(table_name, [])
        pk_values = [str(element.get(f, '')) for f in pk_fields]
        dedup_key = f"{table_name}|{'|'.join(pk_values)}"
        yield (dedup_key, element)


# ──────────────────────────────────────────────────────────────────────────────
# DoFn 3: STATEFUL DEDUP
# ──────────────────────────────────────────────────────────────────────────────
class StatefulDedupFn(beam.DoFn):
    BEST_SEQ     = ReadModifyWriteStateSpec('best_seq', beam.coders.StrUtf8Coder())
    EXPIRY_TIMER = TimerSpec('expiry', TimeDomain.REAL_TIME)

    def __init__(self, table_name):
        self.table_name = table_name

    def process(self,
                element,
                best_seq=beam.DoFn.StateParam(BEST_SEQ),
                expiry_timer=beam.DoFn.TimerParam(EXPIRY_TIMER)):

        dedup_key, record = element
        incoming_seq      = record.get('cdc_sequence_number', '')
        current_best      = best_seq.read() or ''

        expiry_timer.set(Timestamp.of(time.time() + STATE_TTL))

        if incoming_seq > current_best:
            best_seq.write(incoming_seq)
            yield record
        else:
            _m_stale.inc()

    @on_timer(EXPIRY_TIMER)
    def on_expiry(self, best_seq=beam.DoFn.StateParam(BEST_SEQ)):
        best_seq.clear()
        _m_state_expired.inc()


# ──────────────────────────────────────────────────────────────────────────────
# NUMERIC GUARD — cegah NumberFormatException di Java/BQ Storage Write API
# ──────────────────────────────────────────────────────────────────────────────
_NUMERIC_RE = re.compile(r'^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$')
_NULL_STRS  = frozenset({
    '', 'none', 'null', 'n/a', 'na', '-', 'nan',
    'inf', 'infinity', '-inf', '+inf', '#n/a', '#null!',
})

def _safe_numeric(val):
    """Return cleaned string jika numerik valid, else None."""
    s = str(val).strip()
    if s.lower() in _NULL_STRS:
        return None
    return s if _NUMERIC_RE.match(s) else None


# ──────────────────────────────────────────────────────────────────────────────
# DoFn 4: FIX TYPES
# ──────────────────────────────────────────────────────────────────────────────
class FixTypesFn(beam.DoFn):
    def __init__(self, table_name):
        self.table_name = table_name
        self._col_types = None

    def _get_col_types(self):
        if self._col_types is None:
            schema_str = TABLE_SCHEMA_MAPPING.get(self.table_name, "")
            if not schema_str:
                CDCLogger.schema_not_found(self.table_name)
            self._col_types = {
                part.split(':')[0].strip(): part.split(':')[1].strip().upper()
                for part in schema_str.split(',') if ':' in part
            }
            self._col_types['cdc_change_type']     = 'STRING'
            self._col_types['cdc_sequence_number'] = 'STRING'
            self._col_types['TipeToko']             = 'STRING'
            self._col_types['bq_ingestion_time']    = 'STRING'
        return self._col_types

    def process(self, element):
        col_types = self._get_col_types()

        for col in TRASH_COLS:
            element.pop(col, None)

        new_data = {}
        for col, dtype in col_types.items():
            if col not in element or element[col] is None:
                continue
            val = element[col]
            try:
                if dtype in ('INTEGER', 'INT64'):
                    s = _safe_numeric(val)
                    new_data[col] = int(float(s)) if s is not None else None

                elif dtype in ('FLOAT', 'FLOAT64', 'NUMERIC', 'BIGNUMERIC'):
                    s = _safe_numeric(val)
                    new_data[col] = float(s) if s is not None else None

                elif dtype in ('BOOL', 'BOOLEAN'):
                    new_data[col] = str(val).lower() in ('true', '1', 'yes')

                elif dtype == 'DATE':
                    new_data[col] = str(val).strip()[:10]

                elif dtype in ('DATETIME', 'TIMESTAMP'):
    
                    raw = _normalize_datetime_str(str(val))
                    new_data[col] = raw[:26]

                else:
                    new_data[col] = str(val)

            except Exception:
                CDCLogger.type_cast_warning(
                    table_name=self.table_name,
                    column=col, dtype=dtype,
                    original_value=str(val)
                )
                new_data[col] = None

        yield new_data


# ──────────────────────────────────────────────────────────────────────────────
# PIPELINE
# ──────────────────────────────────────────────────────────────────────────────
def run():
    subs_list = [
        "pb-StokProdukToko-raw-sub-pull",                "mb-StokProdukToko-raw-sub-pull",
        "pb-Imen_Trans_Header-raw-sub-pull",              "mb-Imen_Trans_Header-raw-sub-pull",
        "pb-Imen_Trans_Questioner-raw-sub-pull",          "mb-Imen_Trans_Questioner-raw-sub-pull",
        "pb-Imen_Trans_Status_Hist-raw-sub-pull",         "mb-Imen_Trans_Status_Hist-raw-sub-pull",
        "pb-TransaksiTokoHeader-raw-sub-pull",            "mb-TransaksiTokoHeader-raw-sub-pull",
        "pb-TransaksiTokoDetail-raw-sub-pull",            "mb-TransaksiTokoDetail-raw-sub-pull",
        "pb-SMITransaksiTokoPerjenisMember-raw-sub-pull", "mb-SMITransaksiTokoPerjenisMember-raw-sub-pull",
        "pb-SMITransaksiOdometerMember-raw-sub-pull",     "mb-SMITransaksiOdometerMember-raw-sub-pull",
        "pb-Imen_Trans_Cekup_Service-raw-sub-pull",       "mb-Imen_Trans_Cekup_Service-raw-sub-pull",
        "pb-TransaksiReturSalesDetail-raw-sub-pull",      "mb-TransaksiReturSalesDetail-raw-sub-pull",
        "pb-SMITblTransaksiPosisiProduk-raw-sub-pull", "mb-SMITblTransaksiPosisiProduk-raw-sub-pull"
    ]

    options = PipelineOptions([
        '--streaming',
        f'--project={PROJECT_ID}',
        f'--region={REGION}',
        '--job_name=prod-bronze-store-pb-mb',
        f'--temp_location={BUCKET_NAME}/temp',
        '--runner=DataflowRunner',
        '--machine_type=n2-standard-4',
        '--num_workers=1',
        '--max_num_workers=4',
        '--autoscaling_algorithm=THROUGHPUT_BASED',
        '--experiments=use_runner_v2',
        '--enable_streaming_engine',
        '--save_main_session',
        '--disk_size_gb=50',
    ])

    with beam.Pipeline(options=options) as p:
        pb_errors = []
        mb_errors = []

        for sub in subs_list:
            prefix      = "mb" if sub.startswith("mb-") else "pb"
            table_match = re.search(r'-(.*?)-raw', sub)
            if not table_match:
                continue

            table_name      = table_match.group(1)
            dataset_id      = PB_DATASET_ID if prefix == "pb" else MB_DATASET_ID
            full_table_spec = f"{PROJECT_ID}:{dataset_id}.{table_name}"
            raw_schema      = TABLE_SCHEMA_MAPPING.get(table_name, "")
            schema          = schema_str_to_beam(raw_schema)

            CDCLogger.pipeline_start(sub, table_name, prefix)

            raw_out = (
                p
                | f'Read_{prefix}_{table_name}' >> beam.io.ReadFromPubSub(
                    subscription=f'projects/{PROJECT_ID}/subscriptions/{sub}')
                | f'CDC_Prep_{prefix}_{table_name}' >> beam.ParDo(
                    NativeCDCPrepareFn(), table_name, prefix
                ).with_outputs('parsing_error', main='main')
            )

            deduped = (
                raw_out['main']
                | f'MakeKey_{prefix}_{table_name}' >> beam.ParDo(
                    MakeDedupKeyFn(), table_name)
                | f'StatefulDedup_{prefix}_{table_name}' >> beam.ParDo(
                    StatefulDedupFn(table_name))
            )

            (
                deduped
                | f'FixTypes_{prefix}_{table_name}' >> beam.ParDo(FixTypesFn(table_name))
                | f'Write_{prefix}_{table_name}' >> beam.io.WriteToBigQuery(
                    table=full_table_spec,
                    method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
                    schema=schema,
                    ignore_unknown_columns=True,
                    write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                    create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                    use_at_least_once=True,
                    additional_bq_parameters={'ignoreUnknownValues': True}
                )
            )

            if prefix == "pb":
                pb_errors.append(raw_out['parsing_error'])
            else:
                mb_errors.append(raw_out['parsing_error'])

        if pb_errors:
            (pb_errors
             | 'FlattenPBErrors' >> beam.Flatten()
             | 'WritePBErrorLog' >> beam.io.WriteToBigQuery(
                 f"{PROJECT_ID}:{PB_DATASET_ID}.error_logs",
                 schema=ERROR_LOG_SCHEMA,
                 method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
                 write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                 create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                 use_at_least_once=True,
             ))

        if mb_errors:
            (mb_errors
             | 'FlattenMBErrors' >> beam.Flatten()
             | 'WriteMBErrorLog' >> beam.io.WriteToBigQuery(
                 f"{PROJECT_ID}:{MB_DATASET_ID}.error_logs",
                 schema=ERROR_LOG_SCHEMA,
                 method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
                 write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                 create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                 use_at_least_once=True,
             ))


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(message)s')
    run()