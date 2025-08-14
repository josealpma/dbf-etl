import os
import sys
import json
import logging
import hashlib
import time
import re
from datetime import datetime, date
from typing import Callable, List, Tuple, Dict, Iterable
from collections import OrderedDict
from decimal import Decimal, InvalidOperation
import random

import psutil
from dbfread import DBF, FieldParser
from sqlalchemy import create_engine, MetaData, Table, select, text
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.sql import tuple_
from sqlalchemy.sql.sqltypes import (
    Integer, BigInteger, SmallInteger, Numeric, DECIMAL, Float,
    Date, DateTime, String, Text, CHAR
)
from sqlalchemy import exc as sa_exc

from etl.control import actualizar_fecha

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# Base dir para PyInstaller o desarrollo
if getattr(sys, "frozen", False):
    BASE_DIR = sys._MEIPASS
else:
    BASE_DIR = os.path.dirname(os.path.abspath(sys.argv[0]))

CONFIG_PATH = os.path.join(BASE_DIR, "config", "config.json")
SCHEMA_PATH = os.path.join(BASE_DIR, "config", "schemas.json")


# --------------------------
# Carga de configuración
# --------------------------
def cargar_config() -> dict:
    with open(CONFIG_PATH, encoding="utf-8") as f:
        return json.load(f)


def cargar_schemas() -> dict:
    with open(SCHEMA_PATH, encoding="utf-8") as f:
        return json.load(f)


# --------------------------
# Normalización / parsing
# --------------------------
_WEIRD_ZERO_TOKENS = {"", "0/0/0", "00/00/0000", "00000000", "0-0-0", "0x0/0x0/0x0", "0\\0\\0"}

def _clean_number_string(s: str) -> str:
    if s is None:
        return ""
    s = str(s).strip()
    s = s.replace(",", ".")  # coma -> punto
    s = re.sub(r"0x0", "0", s, flags=re.IGNORECASE)
    s = re.sub(r"[^0-9\.\-]", "", s)     # deja solo dígitos, punto, signo
    s = re.sub(r"(?<!^)-", "", s)        # elimina signos intermedios
    s = re.sub(r"(\.+)", ".", s)         # colapsa puntos consecutivos
    return s


def _parse_decimal(s: str):
    s2 = _clean_number_string(str(s))
    if s2 in ("", "-", "."):
        return None
    try:
        return Decimal(s2)
    except InvalidOperation:
        return None


def _try_parse_date_str(s: str):
    if s is None:
        return None
    s = str(s).strip()
    if s in _WEIRD_ZERO_TOKENS:
        return None
    if re.fullmatch(r"\d{8}", s):
        try:
            return datetime.strptime(s, "%Y%m%d").date()
        except Exception:
            pass
    if re.fullmatch(r"\d{1,2}/\d{1,2}/\d{4}", s):
        for fmt in ("%d/%m/%Y", "%m/%d/%Y"):
            try:
                return datetime.strptime(s, fmt).date()
            except Exception:
                continue
        return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        try:
            return datetime.strptime(s, "%Y-%m-%d").date()
        except Exception:
            return None
    if re.search(r"[A-Za-zxX]", s):
        return None
    return None


class LenientFieldParser(FieldParser):
    """Parser tolerante; evita que datos sucios rompan el iterador."""
    def parseC(self, field, data):
        if data is None:
            return None
        s = data.decode(self.encoding, errors="ignore") if isinstance(data, (bytes, bytearray)) else str(data)
        return s.strip()

    def parseN(self, field, data):
        s = data.decode(self.encoding, errors="ignore") if isinstance(data, (bytes, bytearray)) else str(data)
        val = _parse_decimal(s)
        if isinstance(val, Decimal):
            if val == val.to_integral():
                try:
                    return int(val)
                except Exception:
                    return val
            return val
        return val

    def parseF(self, field, data):
        s = data.decode(self.encoding, errors="ignore") if isinstance(data, (bytes, bytearray)) else str(data)
        return _parse_decimal(s)

    def parseD(self, field, data):
        s = data.decode(self.encoding, errors="ignore") if isinstance(data, (bytes, bytearray)) else str(data)
        return _try_parse_date_str(s)


# --------------------------
# Hash estable
# --------------------------
def calcular_hash_fila(row: dict, cols: List[str]) -> str:
    from decimal import Decimal as _Dec
    def norm(v):
        if v is None:
            return ""
        if isinstance(v, int):
            return str(v)
        if isinstance(v, float):
            return str(int(v)) if v.is_integer() else repr(v)
        if isinstance(v, _Dec):
            s = format(v, "f")
            if "." in s:
                s = s.rstrip("0").rstrip(".")
            return s
        if isinstance(v, (date, datetime)):
            return v.strftime("%Y-%m-%d")
        return str(v).strip()
    if not cols:
        return ""
    parts = [norm(row.get(c)) for c in cols]
    s = "|".join(parts)
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


# --------------------------
# Column mapping
# --------------------------
def build_rename_map(entry: dict) -> Dict[str, str]:
    return {c["SOURCE"].lower(): c["TARGET"] for c in entry["TARGET"]["COLUMNS"]}


def transform_row(dbf_row: dict, rename_map: Dict[str, str], target_cols: List[str]) -> dict:
    lower_row = {k.lower(): v for k, v in dbf_row.items()}
    out = {target: lower_row.get(src_lower) for src_lower, target in rename_map.items()}
    for t in target_cols:  # garantiza todas las columnas
        out.setdefault(t, None)
    return out


# --------------------------
# Apertura DBF (compat)
# --------------------------
def open_dbf_compat(dbf_path: str, encoding: str, parser_cls):
    base_kwargs = dict(load=False, ignore_missing_memofile=True, parserclass=parser_cls)
    try:
        return DBF(dbf_path, encoding=encoding, char_decode_errors="ignore", **base_kwargs)
    except TypeError as e:
        logging.info("DBF compat: 'char_decode_errors' no soportado (%s), reintentando sin él.", e)
    try:
        return DBF(dbf_path, encoding=encoding, **base_kwargs)
    except TypeError as e:
        logging.info("DBF compat: 'encoding' no soportado (%s), reintentando sin encoding.", e)
    return DBF(dbf_path, **base_kwargs)


def stream_dbf_rows(dbf_path: str, encoding: str) -> Tuple[int, Iterable[dict]]:
    table = open_dbf_compat(dbf_path, encoding, LenientFieldParser)
    total = len(table)  # lee del header; no carga todo
    return total, iter(table)


# --------------------------
# Deduplicación en chunk
# --------------------------
def dedupe_chunk_by_keys(rows: List[dict], key_cols: List[str]) -> List[dict]:
    if not key_cols:
        return rows
    idx = OrderedDict()
    for r in rows:
        key = tuple(r.get(k) for k in key_cols)
        idx[key] = r  # última gana
    return list(idx.values())


def make_key_tuples(rows: List[dict], key_cols: List[str]) -> List[Tuple]:
    return [tuple(r.get(k) for k in key_cols) for r in rows]


# --------------------------
# Tipado según MySQL
# --------------------------
def load_mysql_column_types(engine, table_name: str) -> Dict[str, object]:
    meta = MetaData()
    tbl = Table(table_name, meta, autoload_with=engine)
    return {c.name: c.type for c in tbl.columns}


def coerce_row_types(row: dict, coltypes: Dict[str, object], hash_field: str) -> dict:
    out = dict(row)
    for name, typ in coltypes.items():
        if name == hash_field:
            continue
        v = out.get(name)
        if isinstance(typ, (Numeric, DECIMAL, Float)):
            if v is None or isinstance(v, (int, float, Decimal)):
                continue
            out[name] = _parse_decimal(str(v))
        elif isinstance(typ, (Integer, BigInteger, SmallInteger)):
            if v is None or isinstance(v, int):
                continue
            nv = _parse_decimal(str(v))
            if isinstance(nv, Decimal):
                out[name] = int(nv) if nv == nv.to_integral_value() else None
            else:
                out[name] = None
        elif isinstance(typ, Date):
            if v is None or isinstance(v, date):
                continue
            out[name] = _try_parse_date_str(v)
        elif isinstance(typ, DateTime):
            if v is None or isinstance(v, datetime):
                continue
            d = _try_parse_date_str(v)
            out[name] = datetime.combine(d, datetime.min.time()) if d else None
        elif isinstance(typ, (String, Text, CHAR)):
            if v is None:
                continue
            out[name] = str(v).strip()
        else:
            pass
    return out


# --------------------------
# Filtro incremental (hash)
# --------------------------
def fetch_existing_hashes(engine, table_name: str, key_cols: List[str], hash_field: str, key_tuples: List[Tuple]) -> Dict[Tuple, str]:
    if not key_tuples:
        return {}
    meta = MetaData()
    tbl = Table(table_name, meta, autoload_with=engine)
    with engine.connect() as conn:
        if len(key_cols) == 1:
            k = key_cols[0]
            stmt = select(tbl.c[k], tbl.c[hash_field]).where(tbl.c[k].in_([kt[0] for kt in key_tuples]))
            rows = conn.execute(stmt).mappings()
            return {(r[key_cols[0]],): r[hash_field] for r in rows}
        else:
            cols = [tbl.c[k] for k in key_cols]
            stmt = select(*cols, tbl.c[hash_field]).where(tuple_(*cols).in_(key_tuples))
            rows = conn.execute(stmt).mappings()
            out = {}
            for r in rows:
                key = tuple(r[k] for k in key_cols)
                out[key] = r[hash_field]
            return out


def filter_chunk_new_or_changed(engine, table_name: str, key_cols: List[str], hash_field: str, rows: List[dict]) -> List[dict]:
    if not rows:
        return []
    key_tuples = make_key_tuples(rows, key_cols)
    existing = fetch_existing_hashes(engine, table_name, key_cols, hash_field, key_tuples)
    out = []
    for r in rows:
        k = tuple(r.get(c) for c in key_cols)
        if existing.get(k) != r.get(hash_field):
            out.append(r)
    return out


# --------------------------
# Upsert (con micro-lotes adaptativos)
# --------------------------
def upsert_rows_chunk(
    engine,
    table_name: str,
    key_cols: List[str],
    rows: List[dict],
    hash_field: str,
    hash_enabled: bool,
    perf: Dict[str, object]  # parámetros de rendimiento
) -> int:
    """
    Upsert en micro-lotes adaptativos:
      - parte el flush en sub-lotes (page_size)
      - si un sub-lote tarda > slow_sec, reduce a la mitad
      - si varios sub-lotes van rápidos (< fast_sec), aumenta gradualmente
      - reintenta ante deadlock (1213) o lock wait timeout (1205) con backoff
      - devuelve la cantidad ENVIADA (no rowcount del server)
    """
    if not rows:
        return 0

    meta = MetaData()
    tbl = Table(table_name, meta, autoload_with=engine)

    # columnas existentes en la tabla
    tbl_cols = {c.name for c in tbl.columns}

    # poda de columnas y manejo de row_hash opcional
    pruned_rows = [{k: v for k, v in r.items() if k in tbl_cols} for r in rows]
    if not hash_enabled:
        for r in pruned_rows:
            r.pop(hash_field, None)

    # detectar KEYS ausentes
    missing_keys = [k for k in key_cols if k not in tbl_cols]

    # sentencia base
    stmt = None
    if not missing_keys:
        stmt = mysql_insert(tbl)
        base_keys = list(pruned_rows[0].keys())
        upd = {c.name: stmt.inserted[c.name]
               for c in tbl.columns if c.name not in key_cols and c.name in base_keys}
        if not hash_enabled and 'row_hash' in upd:
            upd.pop('row_hash', None)
        if hash_enabled and (hash_field in base_keys) and (hash_field in tbl_cols):
            upd[hash_field] = stmt.inserted[hash_field]
        stmt = stmt.on_duplicate_key_update(**upd)

    # parámetros adaptativos (con defaults conservadores)
    adaptive   = bool(perf.get("adaptive", True))
    page_size  = int(perf.get("init_page", 4000))
    min_page   = int(perf.get("min_page", 500))
    max_page   = int(perf.get("max_page", 20000))
    slow_sec   = float(perf.get("slow_sec", 6.0))
    fast_sec   = float(perf.get("fast_sec", 1.2))    # si tarda menos que esto, podemos crecer
    grow_step  = float(perf.get("grow_step", 1.35))  # factor de crecimiento suave
    retry_max  = int(perf.get("retry_max", 4))

    page_size = max(min_page, min(page_size, len(pruned_rows), max_page))
    good_streak = 0

    sent = 0
    i = 0
    while i < len(pruned_rows):
        j = min(i + page_size, len(pruned_rows))
        page = pruned_rows[i:j]

        tries = 0
        while True:
            t0 = time.time()
            try:
                with engine.begin() as conn:
                    # transacción corta por sub-lote
                    if missing_keys:
                        conn.execute(tbl.insert(), page)
                    else:
                        conn.execute(stmt, page)
                # éxito
                elapsed = time.time() - t0
                # auto-tuning: si fue rápido, acumulamos "racha buena"
                if adaptive and elapsed < fast_sec and page_size < max_page:
                    good_streak += 1
                    if good_streak >= 2:  # dos sublotes rápidos seguidos => crece
                        new_size = int(min(max_page, page_size * grow_step))
                        if new_size > page_size:
                            logging.info("Sub-lote %d filas en %.2fs (<%.2fs). ↑ page_size %d→%d",
                                         page_size, elapsed, fast_sec, page_size, new_size)
                            page_size = new_size
                        good_streak = 0
                else:
                    good_streak = 0
                break
            except sa_exc.OperationalError as e:
                # código MySQL (pymysql / mysqlclient)
                code = None
                try:
                    code = int(getattr(e.orig, "args", [None, None])[0])
                except Exception:
                    pass
                # Deadlock / Lock wait timeout => backoff + reducción
                if code in (1213, 1205) and tries < retry_max:
                    tries += 1
                    if adaptive and page_size > min_page:
                        new_size = max(min_page, page_size // 2)
                        logging.warning("Upsert retry %d (MySQL %s). ↓ page_size %d→%d",
                                        tries, code, page_size, new_size)
                        page_size = new_size
                    # pequeño jitter para evitar reconvergencia de locks
                    time.sleep(0.15 + random.random() * 0.25)
                    # recomputar ventana con nuevo page_size
                    j = min(i + page_size, len(pruned_rows))
                    page = pruned_rows[i:j]
                    continue
                # otros errores -> propaga
                raise
            finally:
                # si fue muy lento, reduce para el siguiente sublote
                elapsed = time.time() - t0
                if adaptive and elapsed > slow_sec and page_size > min_page:
                    new_size = max(min_page, page_size // 2)
                    if new_size < page_size:
                        logging.info("Sub-lote %d filas tardó %.2fs (>%.2fs). ↓ page_size %d→%d",
                                     page_size, elapsed, slow_sec, page_size, new_size)
                        page_size = new_size

        sent += len(page)
        i = j

    return sent


# --------------------------
# Log
# --------------------------
def log_sync_history(mysql_uri: str, dbf_name: str, sync_time: datetime, rows_processed: int, rows_upserted: int, time_elapsed: int, chunk_size: int, mem_used_mb: float):
    engine = create_engine(mysql_uri, connect_args={"charset": "utf8mb4"})
    stmt = text("""
      INSERT INTO tbl_sync_log
        (dbf_name, sync_time, rows_processed, rows_upserted,
         time_elapsed, chunk_size, mem_used_mb)
      VALUES (:dbf, :ts, :rp, :ri, :te, :cs, :mem)
    """)
    with engine.begin() as conn:
        conn.execute(stmt, {
            "dbf": dbf_name,
            "ts":  sync_time,
            "rp":  rows_processed,
            "ri":  rows_upserted,
            "te":  time_elapsed,
            "cs":  chunk_size,
            "mem": mem_used_mb
        })


# --------------------------
# Orquestador (con flush por tiempo y cancelación opcional)
# --------------------------
def ejecutar_etl_con_progreso(
    dbf_name: str,
    chunk_size: int,
    progress_callback: Callable[[int], None],
    should_stop: Callable[[], bool] = lambda: False  # <- para cancelar desde UI si lo necesitas
) -> str:
    """
    Optimiza solo del lado cliente (sin tocar variables del server):
      - micro-lotes adaptativos
      - reintentos con backoff ante 1213/1205
      - transacciones cortas por sub-lote
    Mantiene rows_processed / rows_upserted como los tienes.
    """
    start_time = time.time()
    proc = psutil.Process()
    peak_mem_mb = round(proc.memory_info().rss / (1024**2), 2)

    cfg = cargar_config()
    flush_every_seconds = float(cfg.get("FLUSH_EVERY_SECONDS", 2.0))  # flush por tiempo

    # parámetros de rendimiento (opcionales en config.json)
    perf = {
        "adaptive": bool(cfg.get("UPSERT_ADAPTIVE", True)),
        "init_page": int(cfg.get("UPSERT_PAGE_INIT", 4000)),
        "min_page":  int(cfg.get("UPSERT_PAGE_MIN", 500)),
        "max_page":  int(cfg.get("UPSERT_PAGE_MAX", 20000)),
        "slow_sec":  float(cfg.get("UPSERT_SLOW_SEC", 6.0)),
        "fast_sec":  float(cfg.get("UPSERT_FAST_SEC", 1.2)),
        "grow_step": float(cfg.get("UPSERT_GROW_STEP", 1.35)),
        "retry_max": int(cfg.get("UPSERT_RETRY_MAX", 4)),
    }

    schemas = cargar_schemas()
    entries = schemas["ENTRIES"].get("CATALOGS", []) + schemas["ENTRIES"].get("TRANSACTIONAL", [])
    entry = next(e for e in entries if e["DBF"].lower() == dbf_name.lower())

    table_name = entry["TARGET"]["TABLE"]
    key_cols   = entry.get("KEYS")   or entry["TARGET"].get("KEYS", [])
    hash_cols  = entry.get("HASHES") or entry["TARGET"].get("HASHES", [])
    hash_field = entry.get("HASH_FIELD", "row_hash")

    rename_map  = build_rename_map(entry)
    target_cols = [c["TARGET"] for c in entry["TARGET"]["COLUMNS"]]

    engine   = create_engine(cfg["MYSQL_URI"], pool_pre_ping=True, pool_recycle=3600,
                             pool_size=8, max_overflow=16,
                             connect_args={"charset": "utf8mb4"})
    coltypes = load_mysql_column_types(engine, table_name)
    has_hash_col = hash_field in coltypes
    has_hash_enabled = has_hash_col and bool(hash_cols)  # activa lógica de hash solo si ambas condiciones se cumplen

    dbf_path     = os.path.join(cfg["DBF_DIR"], f"{dbf_name}.DBF")
    dbf_encoding = cfg.get("DBF_ENCODING", "latin-1")
    total_rows, row_iter = stream_dbf_rows(dbf_path, dbf_encoding)

    processed = 0
    upserted_total = 0
    buffer: List[dict] = []

    BAD_SAMPLE_LIMIT = 10
    bad_sample = []

    # progreso (throttling)
    progress_callback(0)
    last_tick = time.time()
    progress_step_rows = max(1000, max(1, chunk_size // 8))

    # flush por tiempo
    last_flush = time.time()

    def tick_progress(force: bool = False):
        nonlocal last_tick
        if total_rows and total_rows > 0:
            pct = int((processed / total_rows) * 100)
            now = time.time()
            if force or processed % progress_step_rows == 0 or (now - last_tick) >= 0.25:
                progress_callback(min(99, max(0, pct)))
                last_tick = now

    def flush_chunk(buf: List[dict], reason: str) -> int:
        if not buf or should_stop():
            return 0
        # hash habilitado => dedupe + filtro incremental
        if has_hash_enabled:
            deduped = dedupe_chunk_by_keys(buf, key_cols)
            to_upsert = filter_chunk_new_or_changed(engine, table_name, key_cols, hash_field, deduped)
        else:
            # sin hashes => no dedupe para respetar 1:1 dentro del flujo
            to_upsert = buf
        if not to_upsert or should_stop():
            return 0
        logging.info("Flush %s: %d filas -> %s", reason, len(to_upsert), table_name)
        return upsert_rows_chunk(engine, table_name, key_cols, to_upsert, hash_field, has_hash_enabled, perf)

    it = iter(row_iter)
    try:
        while not should_stop():
            try:
                raw = next(it)
            except StopIteration:
                break
            except Exception as ex:
                if len(bad_sample) < BAD_SAMPLE_LIMIT:
                    bad_sample.append({"error": f"iter_next: {ex}", "row": "<no disponible>"})
                tick_progress()
                continue

            try:
                row = transform_row(raw, rename_map, target_cols)
                row = coerce_row_types(row, coltypes, hash_field)
                if has_hash_enabled:
                    row[hash_field] = calcular_hash_fila(row, hash_cols)

                buffer.append(row)
                processed += 1
                tick_progress()

                # Flush por tamaño/tiempo
                now = time.time()
                do_flush = (len(buffer) >= chunk_size) or (
                    flush_every_seconds > 0 and (now - last_flush) >= flush_every_seconds
                )
                if do_flush:
                    upserted_total += flush_chunk(buffer, "size/time")
                    buffer.clear()
                    last_flush = now

                    rss_mb = round(proc.memory_info().rss / (1024**2), 2)
                    peak_mem_mb = max(peak_mem_mb, rss_mb)

            except Exception as ex:
                if len(bad_sample) < BAD_SAMPLE_LIMIT:
                    try:
                        bad_sample.append({"error": str(ex), "row": dict(raw)})
                    except Exception:
                        bad_sample.append({"error": str(ex), "row": "<unserializable>"})
                continue

        # Flush final si no se canceló
        if buffer and not should_stop():
            upserted_total += flush_chunk(buffer, "final")
            buffer.clear()

    finally:
        end_time = time.time()
        time_elapsed = int(end_time - start_time)
        rss_mb = round(proc.memory_info().rss / (1024**2), 2)
        peak_mem_mb = max(peak_mem_mb, rss_mb)
        sync_time = datetime.now()

        # cierra barra
        progress_callback(100 if not should_stop() else 0)

        # Mantengo tus métricas tal cual
        log_sync_history(
            cfg["MYSQL_URI"], dbf_name, sync_time,
            rows_processed=processed,
            rows_upserted=upserted_total,
            time_elapsed=time_elapsed,
            chunk_size=chunk_size,
            mem_used_mb=peak_mem_mb
        )

        actualizar_fecha(dbf_name, sync_time.isoformat(sep=" ", timespec="seconds"))

        try:
            engine.dispose()
        except Exception:
            pass

        if bad_sample:
            logging.warning("Se detectaron filas problemáticas (muestra máx %d):", BAD_SAMPLE_LIMIT)
            for i, b in enumerate(bad_sample, 1):
                logging.warning("Fila mala %d: %s", i, b["error"])

    return f"Procesadas: {processed}, upsert: {upserted_total}, duración: {time_elapsed}s, pico memoria: {peak_mem_mb} MB."
