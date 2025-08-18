# etl/etl_core.py
import os
import sys
import json
import csv
import logging
import hashlib
import time
import re
from datetime import datetime, date
from typing import Callable, List, Tuple, Dict, Iterable
from decimal import Decimal, InvalidOperation

import psutil
from dbfread import DBF, FieldParser

# (Opcional) si tu app actualiza una marca de tiempo
try:
    from etl.control import actualizar_fecha
except Exception:
    actualizar_fecha = None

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
    s = s.replace(",", ".")                 # coma -> punto
    s = re.sub(r"0x0", "0", s, flags=re.IGNORECASE)
    s = re.sub(r"[^0-9\.\-]", "", s)        # deja dígitos, punto y signo
    s = re.sub(r"(?<!^)-", "", s)           # elimina signos intermedios
    s = re.sub(r"(\.+)", ".", s)            # colapsa puntos repetidos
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
    """Parser tolerante para DBF: evita que datos sucios rompan el iterador."""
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
    s = "|".join(norm(row.get(c)) for c in cols)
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
    except TypeError:
        pass
    try:
        return DBF(dbf_path, encoding=encoding, **base_kwargs)
    except TypeError:
        pass
    return DBF(dbf_path, **base_kwargs)

def stream_dbf_rows(dbf_path: str, encoding: str) -> Tuple[int, Iterable[dict]]:
    table = open_dbf_compat(dbf_path, encoding, LenientFieldParser)
    total = len(table)  # usa header; no carga todo
    return total, iter(table)


# --------------------------
# CSV helpers
# --------------------------
def _ensure_dir(path: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)

def _to_csv_str(v, null_token: str = r"\N"):
    if v is None:
        return null_token
    if isinstance(v, Decimal):
        s = format(v, "f")
        if "." in s:
            s = s.rstrip("0").rstrip(".")
        return s
    if isinstance(v, (date, datetime)):
        return v.strftime("%Y-%m-%d")
    return str(v)


# --------------------------
# Orquestador: escribe CSV (sin flush size/time)
# --------------------------
def ejecutar_etl_con_progreso(
    dbf_name: str,
    chunk_size: int,  # se ignora para CSV inmediato; se mantiene por compat con la UI
    progress_callback: Callable[[int], None],
    should_stop: Callable[[], bool] = lambda: False
) -> str:
    """
    Misma interfaz que tu ETL anterior, pero escribe fila por fila a CSV/TSV.
    - Sin lógica de flush por tamaño/tiempo (escritura inmediata).
    - Calcula hash solo si HASHES no está vacío (se agrega al final).
    - Progreso por filas.
    """
    start_time = time.time()
    proc = psutil.Process()
    peak_mem_mb = round(proc.memory_info().rss / (1024**2), 2)

    cfg = cargar_config()
    schemas = cargar_schemas()

    # Config CSV con defaults compatibles con Workbench
    dbf_dir      = cfg.get("DBF_DIR")
    out_dir      = cfg.get("CSV_OUT_DIR") or os.path.join(BASE_DIR, "csv_out")
    delimiter    = cfg.get("CSV_DELIMITER", ",")
    quotechar    = cfg.get("CSV_QUOTECHAR", '"')
    escapechar   = cfg.get("CSV_ESCAPECHAR", "\\")
    line_ending  = cfg.get("CSV_LINETERMINATOR", "\r\n")
    null_token   = cfg.get("CSV_NULL", r"\N")
    add_header   = bool(cfg.get("CSV_INCLUDE_HEADER", True))
    dbf_encoding = cfg.get("DBF_ENCODING", "latin-1")

    # Entrada de schema
    entries = schemas["ENTRIES"].get("CATALOGS", []) + schemas["ENTRIES"].get("TRANSACTIONAL", [])
    entry   = next(e for e in entries if e["DBF"].lower() == dbf_name.lower())

    table_name  = entry["TARGET"]["TABLE"]
    rename_map  = build_rename_map(entry)
    target_cols = [c["TARGET"] for c in entry["TARGET"]["COLUMNS"]]
    hash_cols   = entry.get("HASHES") or entry["TARGET"].get("HASHES", [])
    hash_field  = entry.get("HASH_FIELD", "row_hash")
    hash_enabled = bool(hash_cols)

    # Columnas a escribir (en orden)
    header_cols = list(target_cols) + ([hash_field] if hash_enabled else [])

    # Rutas
    dbf_path = os.path.join(dbf_dir, f"{dbf_name}.DBF")
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_base = f"{table_name}_{ts}.csv" if delimiter == "," else f"{table_name}_{ts}.tsv"
    out_path = os.path.join(out_dir, out_base)
    _ensure_dir(out_path)

    # Abrimos writer una vez; escribimos cada fila inmediatamente
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(
            f,
            delimiter=delimiter,
            quotechar=quotechar,
            escapechar=escapechar,
            lineterminator=line_ending,
            quoting=csv.QUOTE_MINIMAL,
            doublequote=False  # usa escapechar en vez de ""
        )
        if add_header:
            writer.writerow(header_cols)

        total_rows, row_iter = stream_dbf_rows(dbf_path, dbf_encoding)

        processed = 0
        written   = 0
        progress_callback(0)

        # progreso throttling ligero (por filas)
        last_tick = time.time()
        progress_step_rows = max(1000, 1 if chunk_size is None else max(1, chunk_size ))

        BAD_SAMPLE_LIMIT = 10
        bad_sample = []

        it = iter(row_iter)
        while not should_stop():
            try:
                raw = next(it)
            except StopIteration:
                break
            except Exception as ex:
                if len(bad_sample) < BAD_SAMPLE_LIMIT:
                    bad_sample.append({"error": f"iter_next: {ex}", "row": "<no disponible>"})
                # sigue
                continue

            try:
                row = transform_row(raw, rename_map, target_cols)
                if hash_enabled:
                    row[hash_field] = calcular_hash_fila(row, hash_cols)

                out_line = [_to_csv_str(row.get(c), null_token) for c in target_cols]
                if hash_enabled:
                    out_line.append(_to_csv_str(row.get(hash_field), null_token))

                writer.writerow(out_line)  # escritura inmediata
                processed += 1
                written   += 1

                # progreso
                if total_rows and total_rows > 0:
                    pct = int((processed / total_rows) * 100)
                    now = time.time()
                    if processed % progress_step_rows == 0 or (now - last_tick) >= 0.25:
                        progress_callback(min(99, max(0, pct)))
                        last_tick = now

                # pico memoria
                rss_mb = round(proc.memory_info().rss / (1024**2), 2)
                peak_mem_mb = max(peak_mem_mb, rss_mb)

            except Exception as ex:
                if len(bad_sample) < BAD_SAMPLE_LIMIT:
                    try:
                        bad_sample.append({"error": str(ex), "row": dict(raw)})
                    except Exception:
                        bad_sample.append({"error": str(ex), "row": "<unserializable>"})
                continue

    # cierre y métricas
    end_time = time.time()
    time_elapsed = int(end_time - start_time)
    progress_callback(100)

    if actualizar_fecha:
        try:
            actualizar_fecha(dbf_name, datetime.now().isoformat(sep=" ", timespec="seconds"))
        except Exception:
            pass

    if bad_sample:
        logging.warning("Se detectaron filas problemáticas (muestra máx %d):", BAD_SAMPLE_LIMIT)
        for i, b in enumerate(bad_sample, 1):
            logging.warning("Fila mala %d: %s", i, b["error"])

    # Mantiene el formato del mensaje: upsert = filas escritas
    return f"Procesadas: {processed}, upsert: {processed}, duración: {time_elapsed}s, pico memoria: {peak_mem_mb} MB. Archivo: {out_path}"
