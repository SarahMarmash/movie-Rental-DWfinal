"""
etl.py — Movie Rental Data Warehouse ETL Pipeline
Source : MySQL Sakila dump (fileDB.sql)
Target : SQLite data warehouse (movie_rental_dw.db)

Stages:
    1. Extract  — parse MySQL dump, extract all OLTP tables
    2. Clean    — trim, standardise casing, deduplicate, cast types
    3. Transform — build dimensions, surrogate keys, bridge tables, facts
    4. Load     — create SQLite DW schema, load in correct order
    5. Validate — run quality checks, export CSV + JSON summary
"""

import re
import json
import sqlite3
import csv
from pathlib import Path
from datetime import datetime, date

# ── Configuration ────────────────────────────────────────────────────────────
SQL_DUMP   = "fileDB.sql"
DW_DB      = "movie_rental_dw.db"
QUALITY_CSV  = "data_quality_report.csv"
SUMMARY_JSON = "etl_run_summary.json"
SENTINEL_DATE_KEY = 99991231   # return_date NULL → "not yet returned"
UNKNOWN_KEY       = -1         # payment with NULL rental_id → unknown film


# ═══════════════════════════════════════════════════════════════════════════════
# STAGE 1 — EXTRACT
# ═══════════════════════════════════════════════════════════════════════════════

def parse_sql_dump(path: str) -> dict[str, list[dict]]:
    """
    Parse a MySQL dump file.
    Returns a dict: { table_name: [ {col: value, ...}, ... ] }
    """
    text = Path(path).read_text(encoding="utf-8", errors="replace")

    # --- collect column names from CREATE TABLE blocks ---
    columns: dict[str, list[str]] = {}
    create_pattern = re.compile(
        r"CREATE TABLE `(\w+)` \((.*?)\);", re.DOTALL
    )
    col_pattern = re.compile(r"^\s+`(\w+)`", re.MULTILINE)
    for m in create_pattern.finditer(text):
        tname = m.group(1)
        cols  = col_pattern.findall(m.group(2))
        columns[tname] = cols

    # --- extract INSERT rows ---
    tables: dict[str, list[dict]] = {t: [] for t in columns}
    insert_pattern = re.compile(
        r"INSERT INTO `(\w+)` VALUES\s*(.*?);", re.DOTALL
    )

    for m in insert_pattern.finditer(text):
        tname = m.group(1)
        if tname not in columns:
            continue
        cols     = columns[tname]
        raw      = m.group(2).strip()
        row_strings = _split_rows(raw)
        for rs in row_strings:
            values = _parse_row(rs)
            if len(values) == len(cols):
                tables[tname].append(dict(zip(cols, values)))

    return tables


def _split_rows(raw: str) -> list[str]:
    """
    Split a VALUES clause into individual row strings.
    Respects quoted strings and _binary blobs so commas inside them
    do not cause false splits.
    """
    rows = []
    depth = 0       # paren depth
    in_quote = False
    in_binary = False
    start = None
    i = 0
    while i < len(raw):
        ch = raw[i]

        if in_binary:
            # inside _binary '...' — scan until unescaped closing quote
            if ch == '\\':
                i += 2
                continue
            elif ch == "'":
                in_binary = False
            i += 1
            continue

        if in_quote:
            if ch == '\\':
                i += 2
                continue
            elif ch == "'":
                in_quote = False
            i += 1
            continue

        # detect _binary keyword
        if raw[i:i+7] == "_binary":
            j = i + 7
            while j < len(raw) and raw[j] == ' ':
                j += 1
            if j < len(raw) and raw[j] == "'":
                in_binary = True
                i = j + 1
                continue

        if ch == "'":
            in_quote = True
            i += 1
            continue

        if ch == '(':
            if depth == 0:
                start = i + 1  # content starts after (
            depth += 1
            i += 1
            continue

        if ch == ')':
            depth -= 1
            if depth == 0 and start is not None:
                rows.append(raw[start:i])
                start = None
            i += 1
            continue

        i += 1
    return rows


def _parse_row(row_str: str) -> list:
    """Parse a single MySQL VALUES row string into a Python list."""
    values = []
    i = 0
    s = row_str.strip()
    while i < len(s):
        # skip leading whitespace
        while i < len(s) and s[i] == ' ':
            i += 1
        if i >= len(s):
            break

        # _binary '...' — geometry/blob: skip the keyword and treat as None
        if s[i:i+7] == "_binary":
            i += 7
            while i < len(s) and s[i] == ' ':
                i += 1
            # now skip the quoted binary string
            if i < len(s) and s[i] == "'":
                i += 1
                while i < len(s):
                    if s[i] == '\\':
                        i += 2
                    elif s[i] == "'":
                        i += 1
                        break
                    else:
                        i += 1
            values.append(None)
        elif s[i] == "'":
            # quoted string
            i += 1
            val = []
            while i < len(s):
                if s[i] == '\\' and i + 1 < len(s):
                    esc = s[i+1]
                    val.append({'n':'\n','t':'\t','r':'\r',
                                "'":"'",'"':'"','\\':'\\'}.get(esc, esc))
                    i += 2
                elif s[i] == "'":
                    i += 1
                    break
                else:
                    val.append(s[i])
                    i += 1
            values.append("".join(val))
        elif s[i:i+4] == "NULL":
            values.append(None)
            i += 4
        else:
            # number or unquoted token
            j = i
            while j < len(s) and s[j] not in (',',):
                j += 1
            token = s[i:j].strip()
            try:
                values.append(int(token))
            except ValueError:
                try:
                    values.append(float(token))
                except ValueError:
                    values.append(token if token else None)
            i = j

        # skip comma + whitespace
        while i < len(s) and s[i] in (' ', ','):
            i += 1
    return values


# ═══════════════════════════════════════════════════════════════════════════════
# STAGE 2 — CLEAN
# ═══════════════════════════════════════════════════════════════════════════════

def _strip(v):
    return v.strip() if isinstance(v, str) else v

def _title(v):
    return v.strip().title() if isinstance(v, str) else v

def _upper(v):
    return v.strip().upper() if isinstance(v, str) else v

def _to_dt(v):
    """Convert MySQL datetime string to Python datetime, or return None."""
    if v is None:
        return None
    if isinstance(v, datetime):
        return v
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(str(v).strip(), fmt)
        except ValueError:
            pass
    return None

def _to_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None

def _dedup(rows: list[dict], key: str) -> list[dict]:
    seen = set()
    out  = []
    for r in rows:
        k = r.get(key)
        if k not in seen:
            seen.add(k)
            out.append(r)
    return out

def clean(tables: dict) -> dict:
    """Apply cleaning rules to all extracted tables."""

    # actor
    for r in tables.get("actor", []):
        r["first_name"] = _title(r.get("first_name"))
        r["last_name"]  = _title(r.get("last_name"))
    tables["actor"] = _dedup(tables["actor"], "actor_id")

    # address
    for r in tables.get("address", []):
        r["address"]  = _strip(r.get("address"))
        r["district"] = _strip(r.get("district"))
        r["postal_code"] = _strip(r.get("postal_code"))
        r["phone"]    = _strip(r.get("phone"))
    tables["address"] = _dedup(tables["address"], "address_id")

    # category
    for r in tables.get("category", []):
        r["name"] = _title(r.get("name"))
    tables["category"] = _dedup(tables["category"], "category_id")

    # city
    for r in tables.get("city", []):
        r["city"] = _title(r.get("city"))
    tables["city"] = _dedup(tables["city"], "city_id")

    # country
    for r in tables.get("country", []):
        r["country"] = _title(r.get("country"))
    tables["country"] = _dedup(tables["country"], "country_id")

    # customer
    for r in tables.get("customer", []):
        r["first_name"]  = _title(r.get("first_name"))
        r["last_name"]   = _title(r.get("last_name"))
        r["email"]       = _strip(r.get("email")) or "unknown@example.com"
        r["create_date"] = _to_dt(r.get("create_date"))
        r["active"]      = int(r.get("active") or 0)
    tables["customer"] = _dedup(tables["customer"], "customer_id")

    # film
    for r in tables.get("film", []):
        r["title"]            = _strip(r.get("title")) or "Unknown Title"
        r["rental_rate"]      = _to_float(r.get("rental_rate"))
        r["replacement_cost"] = _to_float(r.get("replacement_cost"))
        r["special_features"] = _strip(r.get("special_features"))
        r["rating"]           = _strip(r.get("rating"))
    tables["film"] = _dedup(tables["film"], "film_id")

    # language
    for r in tables.get("language", []):
        r["name"] = _strip(r.get("name"))
    tables["language"] = _dedup(tables["language"], "language_id")

    # staff  (exclude password and picture)
    for r in tables.get("staff", []):
        r["first_name"] = _title(r.get("first_name"))
        r["last_name"]  = _title(r.get("last_name"))
        r["email"]      = _strip(r.get("email")) or "unknown@example.com"
        r["username"]   = _strip(r.get("username"))
        r.pop("password", None)
        r.pop("picture",  None)
    tables["staff"] = _dedup(tables["staff"], "staff_id")

    # rental
    for r in tables.get("rental", []):
        r["rental_date"] = _to_dt(r.get("rental_date"))
        r["return_date"] = _to_dt(r.get("return_date"))
    tables["rental"] = _dedup(tables["rental"], "rental_id")

    # payment
    for r in tables.get("payment", []):
        r["amount"]       = _to_float(r.get("amount"))
        r["payment_date"] = _to_dt(r.get("payment_date"))
    tables["payment"] = _dedup(tables["payment"], "payment_id")

    return tables


# ═══════════════════════════════════════════════════════════════════════════════
# STAGE 3 — TRANSFORM
# ═══════════════════════════════════════════════════════════════════════════════

def _date_key(dt) -> int:
    """Convert datetime/date to YYYYMMDD integer key."""
    if dt is None:
        return SENTINEL_DATE_KEY
    if isinstance(dt, str):
        dt = _to_dt(dt)
    if dt is None:
        return SENTINEL_DATE_KEY
    return int(dt.strftime("%Y%m%d"))

def _build_dim_date(rentals, returns, payments) -> list[dict]:
    """Collect all distinct dates from rental_date, return_date, payment_date."""
    date_set = set()
    for dt in rentals + returns + payments:
        if dt:
            date_set.add(dt.date() if isinstance(dt, datetime) else dt)

    rows = []
    for d in sorted(date_set):
        rows.append({
            "date_key":     int(d.strftime("%Y%m%d")),
            "full_date":    d.isoformat(),
            "day_of_week":  d.strftime("%A"),
            "day_number":   d.day,
            "month_number": d.month,
            "month_name":   d.strftime("%B"),
            "quarter":      (d.month - 1) // 3 + 1,
            "year":         d.year,
            "is_weekend":   1 if d.weekday() >= 5 else 0,
        })
    # add sentinel
    rows.append({
        "date_key": SENTINEL_DATE_KEY, "full_date": "9999-12-31",
        "day_of_week": "Unknown", "day_number": 31, "month_number": 12,
        "month_name": "Unknown", "quarter": 4, "year": 9999, "is_weekend": 0,
    })
    return rows


def transform(tables: dict) -> dict:
    """Build all warehouse tables from cleaned OLTP data."""
    dw = {}

    # --- lookup maps ---
    addr  = {r["address_id"]: r for r in tables["address"]}
    city  = {r["city_id"]:    r for r in tables["city"]}
    ctry  = {r["country_id"]: r for r in tables["country"]}
    lang  = {r["language_id"]:r for r in tables["language"]}
    inv   = {r["inventory_id"]: r for r in tables["inventory"]}

    def geo(address_id):
        a = addr.get(address_id, {})
        c = city.get(a.get("city_id"), {})
        co= ctry.get(c.get("country_id"), {})
        return {
            "address":     a.get("address", ""),
            "district":    a.get("district", ""),
            "postal_code": a.get("postal_code", ""),
            "phone":       a.get("phone", ""),
            "city":        c.get("city", ""),
            "country":     co.get("country", ""),
        }

    # ── DIM_DATE ─────────────────────────────────────────
    rental_dates  = [r["rental_date"] for r in tables["rental"]]
    return_dates  = [r["return_date"] for r in tables["rental"] if r["return_date"]]
    payment_dates = [r["payment_date"] for r in tables["payment"]]
    dw["dim_date"] = _build_dim_date(rental_dates, return_dates, payment_dates)

    # ── DIM_CUSTOMER ─────────────────────────────────────
    dw["dim_customer"] = []
    for i, r in enumerate(tables["customer"], start=1):
        g = geo(r.get("address_id"))
        dw["dim_customer"].append({
            "customer_key": i,
            "customer_id":  r["customer_id"],
            "full_name":    f"{r['first_name']} {r['last_name']}",
            "email":        r.get("email"),
            "store_id":     r.get("store_id"),
            "active":       r.get("active", 0),
            "create_date":  r["create_date"].isoformat() if r.get("create_date") else None,
            **g,
        })
    cust_map = {r["customer_id"]: r["customer_key"] for r in dw["dim_customer"]}

    # ── DIM_STAFF ─────────────────────────────────────────
    dw["dim_staff"] = []
    for i, r in enumerate(tables["staff"], start=1):
        dw["dim_staff"].append({
            "staff_key": i,
            "staff_id":  r["staff_id"],
            "full_name": f"{r['first_name']} {r['last_name']}",
            "username":  r.get("username"),
            "email":     r.get("email"),
            "store_id":  r.get("store_id"),
            "active":    r.get("active", 0),
        })
    staff_map = {r["staff_id"]: r["staff_key"] for r in dw["dim_staff"]}

    # ── DIM_STORE ─────────────────────────────────────────
    staff_name = {r["staff_id"]: r["full_name"] for r in dw["dim_staff"]}
    dw["dim_store"] = []
    for i, r in enumerate(tables["store"], start=1):
        g = geo(r.get("address_id"))
        dw["dim_store"].append({
            "store_key":          i,
            "store_id":           r["store_id"],
            "manager_staff_id":   r.get("manager_staff_id"),
            "manager_full_name":  staff_name.get(r.get("manager_staff_id"), ""),
            "address":            g["address"],
            "district":           g["district"],
            "postal_code":        g["postal_code"],
            "city":               g["city"],
            "country":            g["country"],
        })
    store_map = {r["store_id"]: r["store_key"] for r in dw["dim_store"]}

    # ── DIM_LANGUAGE ──────────────────────────────────────
    dw["dim_language"] = []
    for i, r in enumerate(tables["language"], start=1):
        dw["dim_language"].append({
            "language_key": i,
            "language_id":  r["language_id"],
            "name":         r["name"],
        })
    lang_key_map = {r["language_id"]: r["language_key"] for r in dw["dim_language"]}

    # ── DIM_ACTOR ─────────────────────────────────────────
    dw["dim_actor"] = []
    for i, r in enumerate(tables["actor"], start=1):
        dw["dim_actor"].append({
            "actor_key": i,
            "actor_id":  r["actor_id"],
            "first_name":r["first_name"],
            "last_name": r["last_name"],
            "full_name": f"{r['first_name']} {r['last_name']}",
        })
    actor_key_map = {r["actor_id"]: r["actor_key"] for r in dw["dim_actor"]}

    # ── DIM_CATEGORY ──────────────────────────────────────
    dw["dim_category"] = []
    for i, r in enumerate(tables["category"], start=1):
        dw["dim_category"].append({
            "category_key": i,
            "category_id":  r["category_id"],
            "name":         r["name"],
        })
    cat_key_map = {r["category_id"]: r["category_key"] for r in dw["dim_category"]}

    # ── DIM_FILM ──────────────────────────────────────────
    dw["dim_film"] = []
    for i, r in enumerate(tables["film"], start=1):
        dw["dim_film"].append({
            "film_key":         i,
            "film_id":          r["film_id"],
            "title":            r["title"],
            "description":      r.get("description"),
            "release_year":     r.get("release_year"),
            "language_key":     lang_key_map.get(r.get("language_id")),
            "language":         lang.get(r.get("language_id"), {}).get("name"),
            "original_language":lang.get(r.get("original_language_id"), {}).get("name"),
            "rental_duration":  r.get("rental_duration"),
            "rental_rate":      r.get("rental_rate"),
            "length_minutes":   r.get("length"),
            "replacement_cost": r.get("replacement_cost"),
            "rating":           r.get("rating"),
            "special_features": r.get("special_features"),
        })
    film_key_map = {r["film_id"]: r["film_key"] for r in dw["dim_film"]}

    # ── BRIDGE_FILM_ACTOR ────────────────────────────────
    dw["bridge_film_actor"] = []
    for r in tables["film_actor"]:
        fk = film_key_map.get(r["film_id"])
        ak = actor_key_map.get(r["actor_id"])
        if fk and ak:
            dw["bridge_film_actor"].append({"film_key": fk, "actor_key": ak})

    # ── BRIDGE_FILM_CATEGORY ─────────────────────────────
    dw["bridge_film_category"] = []
    for r in tables["film_category"]:
        fk = film_key_map.get(r["film_id"])
        ck = cat_key_map.get(r["category_id"])
        if fk and ck:
            dw["bridge_film_category"].append({"film_key": fk, "category_key": ck})

    # ── FACT_RENTAL ───────────────────────────────────────
    # Build film rental duration lookup
    film_rental_duration = {r["film_id"]: r.get("rental_duration") for r in tables["film"]}

    dw["fact_rental"] = []
    for i, r in enumerate(tables["rental"], start=1):
        inv_row   = inv.get(r.get("inventory_id"), {})
        film_id   = inv_row.get("film_id")
        store_id  = inv_row.get("store_id")
        rd        = r.get("rental_date")
        ret       = r.get("return_date")

        # measures
        if rd and ret:
            diff = (ret - rd).total_seconds() / 86400
            actual_days = round(diff, 4)
        else:
            actual_days = None

        expected_days = film_rental_duration.get(film_id)

        if actual_days is not None and expected_days is not None:
            late_days = max(actual_days - expected_days, 0)
            is_late   = 1 if late_days > 0 else 0
        else:
            late_days = None
            is_late   = None

        dw["fact_rental"].append({
            "rental_key":                   i,
            "rental_id":                    r["rental_id"],
            "rental_date_key":              _date_key(rd),
            "return_date_key":              _date_key(ret),
            "customer_key":                 cust_map.get(r.get("customer_id"), UNKNOWN_KEY),
            "film_key":                     film_key_map.get(film_id, UNKNOWN_KEY),
            "store_key":                    store_map.get(store_id, UNKNOWN_KEY),
            "staff_key":                    staff_map.get(r.get("staff_id"), UNKNOWN_KEY),
            "rental_count":                 1,
            "actual_rental_duration_days":  actual_days,
            "expected_rental_duration_days":expected_days,
            "late_days":                    late_days,
            "is_late":                      is_late,
        })

    # ── FACT_PAYMENT ──────────────────────────────────────
    rental_inv = {r["rental_id"]: r.get("inventory_id") for r in tables["rental"]}

    dw["fact_payment"] = []
    for i, r in enumerate(tables["payment"], start=1):
        rental_id = r.get("rental_id")
        inv_id    = rental_inv.get(rental_id)
        inv_row   = inv.get(inv_id, {}) if inv_id else {}
        film_id   = inv_row.get("film_id")

        dw["fact_payment"].append({
            "payment_key":      i,
            "payment_id":       r["payment_id"],
            "payment_date_key": _date_key(r.get("payment_date")),
            "customer_key":     cust_map.get(r.get("customer_id"), UNKNOWN_KEY),
            "staff_key":        staff_map.get(r.get("staff_id"), UNKNOWN_KEY),
            "film_key":         film_key_map.get(film_id, UNKNOWN_KEY) if film_id else UNKNOWN_KEY,
            "rental_id":        rental_id,
            "payment_count":    1,
            "payment_amount":   r.get("amount"),
        })

    # ── FACT_INVENTORY_SNAPSHOT ───────────────────────────
    # snapshot = one row per (film_id, store_id) — count of inventory copies
    from collections import Counter
    snap_counter = Counter()
    for r in tables["inventory"]:
        snap_counter[(r["film_id"], r["store_id"])] += 1

    snapshot_date_key = _date_key(datetime.today())
    dw["fact_inventory_snapshot"] = []
    for i, ((film_id, store_id), cnt) in enumerate(snap_counter.items(), start=1):
        dw["fact_inventory_snapshot"].append({
            "snapshot_key":      i,
            "snapshot_date_key": snapshot_date_key,
            "film_key":          film_key_map.get(film_id, UNKNOWN_KEY),
            "store_key":         store_map.get(store_id, UNKNOWN_KEY),
            "inventory_count":   cnt,
        })

    return dw


# ═══════════════════════════════════════════════════════════════════════════════
# STAGE 4 — LOAD
# ═══════════════════════════════════════════════════════════════════════════════

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INTEGER PRIMARY KEY,
    full_date    TEXT,
    day_of_week  TEXT,
    day_number   INTEGER,
    month_number INTEGER,
    month_name   TEXT,
    quarter      INTEGER,
    year         INTEGER,
    is_weekend   INTEGER
);

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key INTEGER PRIMARY KEY,
    customer_id  INTEGER,
    full_name    TEXT,
    email        TEXT,
    store_id     INTEGER,
    active       INTEGER,
    create_date  TEXT,
    address      TEXT,
    district     TEXT,
    postal_code  TEXT,
    phone        TEXT,
    city         TEXT,
    country      TEXT
);

CREATE TABLE IF NOT EXISTS dim_staff (
    staff_key  INTEGER PRIMARY KEY,
    staff_id   INTEGER,
    full_name  TEXT,
    username   TEXT,
    email      TEXT,
    store_id   INTEGER,
    active     INTEGER
);

CREATE TABLE IF NOT EXISTS dim_store (
    store_key          INTEGER PRIMARY KEY,
    store_id           INTEGER,
    manager_staff_id   INTEGER,
    manager_full_name  TEXT,
    address            TEXT,
    district           TEXT,
    postal_code        TEXT,
    city               TEXT,
    country            TEXT
);

CREATE TABLE IF NOT EXISTS dim_language (
    language_key INTEGER PRIMARY KEY,
    language_id  INTEGER,
    name         TEXT
);

CREATE TABLE IF NOT EXISTS dim_actor (
    actor_key  INTEGER PRIMARY KEY,
    actor_id   INTEGER,
    first_name TEXT,
    last_name  TEXT,
    full_name  TEXT
);

CREATE TABLE IF NOT EXISTS dim_category (
    category_key INTEGER PRIMARY KEY,
    category_id  INTEGER,
    name         TEXT
);

CREATE TABLE IF NOT EXISTS dim_film (
    film_key          INTEGER PRIMARY KEY,
    film_id           INTEGER,
    title             TEXT,
    description       TEXT,
    release_year      INTEGER,
    language_key      INTEGER,
    language          TEXT,
    original_language TEXT,
    rental_duration   INTEGER,
    rental_rate       REAL,
    length_minutes    INTEGER,
    replacement_cost  REAL,
    rating            TEXT,
    special_features  TEXT,
    FOREIGN KEY (language_key) REFERENCES dim_language(language_key)
);

CREATE TABLE IF NOT EXISTS bridge_film_actor (
    film_key  INTEGER,
    actor_key INTEGER,
    PRIMARY KEY (film_key, actor_key),
    FOREIGN KEY (film_key)  REFERENCES dim_film(film_key),
    FOREIGN KEY (actor_key) REFERENCES dim_actor(actor_key)
);

CREATE TABLE IF NOT EXISTS bridge_film_category (
    film_key     INTEGER,
    category_key INTEGER,
    PRIMARY KEY (film_key, category_key),
    FOREIGN KEY (film_key)     REFERENCES dim_film(film_key),
    FOREIGN KEY (category_key) REFERENCES dim_category(category_key)
);

CREATE TABLE IF NOT EXISTS fact_rental (
    rental_key                    INTEGER PRIMARY KEY,
    rental_id                     INTEGER,
    rental_date_key               INTEGER,
    return_date_key               INTEGER,
    customer_key                  INTEGER,
    film_key                      INTEGER,
    store_key                     INTEGER,
    staff_key                     INTEGER,
    rental_count                  INTEGER,
    actual_rental_duration_days   REAL,
    expected_rental_duration_days REAL,
    late_days                     REAL,
    is_late                       INTEGER,
    FOREIGN KEY (rental_date_key) REFERENCES dim_date(date_key),
    FOREIGN KEY (return_date_key) REFERENCES dim_date(date_key),
    FOREIGN KEY (customer_key)    REFERENCES dim_customer(customer_key),
    FOREIGN KEY (film_key)        REFERENCES dim_film(film_key),
    FOREIGN KEY (store_key)       REFERENCES dim_store(store_key),
    FOREIGN KEY (staff_key)       REFERENCES dim_staff(staff_key)
);

CREATE TABLE IF NOT EXISTS fact_payment (
    payment_key      INTEGER PRIMARY KEY,
    payment_id       INTEGER,
    payment_date_key INTEGER,
    customer_key     INTEGER,
    staff_key        INTEGER,
    film_key         INTEGER,
    rental_id        INTEGER,
    payment_count    INTEGER,
    payment_amount   REAL,
    FOREIGN KEY (payment_date_key) REFERENCES dim_date(date_key),
    FOREIGN KEY (customer_key)     REFERENCES dim_customer(customer_key),
    FOREIGN KEY (staff_key)        REFERENCES dim_staff(staff_key),
    FOREIGN KEY (film_key)         REFERENCES dim_film(film_key)
);

CREATE TABLE IF NOT EXISTS fact_inventory_snapshot (
    snapshot_key      INTEGER PRIMARY KEY,
    snapshot_date_key INTEGER,
    film_key          INTEGER,
    store_key         INTEGER,
    inventory_count   INTEGER,
    FOREIGN KEY (snapshot_date_key) REFERENCES dim_date(date_key),
    FOREIGN KEY (film_key)          REFERENCES dim_film(film_key),
    FOREIGN KEY (store_key)         REFERENCES dim_store(store_key)
);

CREATE TABLE IF NOT EXISTS etl_quality_checks (
    check_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_name   TEXT,
    status      TEXT,
    detail      TEXT,
    checked_at  TEXT
);
"""

LOAD_ORDER = [
    "dim_date", "dim_customer", "dim_staff", "dim_store",
    "dim_language", "dim_actor", "dim_category", "dim_film",
    "bridge_film_actor", "bridge_film_category",
    "fact_rental", "fact_payment", "fact_inventory_snapshot",
]

def load(dw: dict, db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.executescript(SCHEMA_SQL)

    for tname in LOAD_ORDER:
        rows = dw.get(tname, [])
        if not rows:
            continue
        cols        = list(rows[0].keys())
        placeholders= ",".join("?" * len(cols))
        sql         = f"INSERT OR REPLACE INTO {tname} ({','.join(cols)}) VALUES ({placeholders})"
        data        = [tuple(r.get(c) for c in cols) for r in rows]
        conn.executemany(sql, data)

    conn.commit()
    print(f"  Loaded {len(LOAD_ORDER)} tables into {db_path}")
    return conn


# ═══════════════════════════════════════════════════════════════════════════════
# STAGE 5 — VALIDATE
# ═══════════════════════════════════════════════════════════════════════════════

def validate(conn: sqlite3.Connection, tables: dict, dw: dict) -> list[dict]:
    """Run quality checks. Returns list of check result dicts."""
    now    = datetime.now().isoformat(timespec="seconds")
    checks = []

    def record(rule, status, detail):
        checks.append({"rule_name": rule, "status": status,
                        "detail": detail, "checked_at": now})

    def q(sql):
        return conn.execute(sql).fetchone()[0]

    # 1. Row count reconciliation
    for src_table, dw_table in [
        ("rental",  "fact_rental"),
        ("payment", "fact_payment"),
        ("film",    "dim_film"),
        ("customer","dim_customer"),
        ("staff",   "dim_staff"),
        ("store",   "dim_store"),
        ("actor",   "dim_actor"),
        ("category","dim_category"),
        ("language","dim_language"),
    ]:
        src_count = len(tables.get(src_table, []))
        dw_count  = q(f"SELECT COUNT(*) FROM {dw_table}")
        if src_count == dw_count:
            record(f"row_count_{dw_table}", "PASS",
                   f"source={src_count}, warehouse={dw_count}")
        else:
            record(f"row_count_{dw_table}", "FAIL",
                   f"source={src_count}, warehouse={dw_count} — MISMATCH")

    # 2. Missing foreign keys in fact_rental
    unknown_customers = q(f"SELECT COUNT(*) FROM fact_rental WHERE customer_key = {UNKNOWN_KEY}")
    unknown_films     = q(f"SELECT COUNT(*) FROM fact_rental WHERE film_key = {UNKNOWN_KEY}")
    unknown_stores    = q(f"SELECT COUNT(*) FROM fact_rental WHERE store_key = {UNKNOWN_KEY}")
    unknown_staff     = q(f"SELECT COUNT(*) FROM fact_rental WHERE staff_key = {UNKNOWN_KEY}")
    for label, cnt in [("customer_key", unknown_customers), ("film_key", unknown_films),
                       ("store_key", unknown_stores), ("staff_key", unknown_staff)]:
        status = "PASS" if cnt == 0 else "FAIL"
        record(f"missing_fk_fact_rental_{label}", status,
               f"{cnt} rows with unknown {label}")

    # 3. Missing foreign keys in fact_payment
    unk_pay_cust = q(f"SELECT COUNT(*) FROM fact_payment WHERE customer_key = {UNKNOWN_KEY}")
    unk_pay_staff= q(f"SELECT COUNT(*) FROM fact_payment WHERE staff_key = {UNKNOWN_KEY}")
    for label, cnt in [("customer_key", unk_pay_cust), ("staff_key", unk_pay_staff)]:
        status = "PASS" if cnt == 0 else "FAIL"
        record(f"missing_fk_fact_payment_{label}", status,
               f"{cnt} rows with unknown {label}")

    # 4. Duplicate surrogate keys
    for tbl, pk in [
        ("dim_date","date_key"), ("dim_customer","customer_key"),
        ("dim_staff","staff_key"), ("dim_store","store_key"),
        ("dim_film","film_key"), ("dim_actor","actor_key"),
        ("dim_category","category_key"), ("dim_language","language_key"),
        ("fact_rental","rental_key"), ("fact_payment","payment_key"),
    ]:
        dupes = q(f"SELECT COUNT(*) - COUNT(DISTINCT {pk}) FROM {tbl}")
        status = "PASS" if dupes == 0 else "FAIL"
        record(f"duplicate_keys_{tbl}", status, f"{dupes} duplicate {pk} values")

    # 5. Negative payment amounts
    neg = q("SELECT COUNT(*) FROM fact_payment WHERE payment_amount < 0")
    record("negative_payment_amounts", "PASS" if neg == 0 else "FAIL",
           f"{neg} payments with negative amount")

    # 6. Invalid rental durations (return before rental)
    invalid_dur = q("""
        SELECT COUNT(*) FROM fact_rental
        WHERE actual_rental_duration_days IS NOT NULL
          AND actual_rental_duration_days < 0
    """)
    record("invalid_rental_durations", "PASS" if invalid_dur == 0 else "FAIL",
           f"{invalid_dur} rentals where return_date < rental_date")

    # 7. Payments without rentals
    pay_no_rental = q("""
        SELECT COUNT(*) FROM fact_payment
        WHERE rental_id IS NOT NULL
          AND rental_id NOT IN (SELECT rental_id FROM fact_rental)
    """)
    record("payments_without_rentals", "PASS" if pay_no_rental == 0 else "FAIL",
           f"{pay_no_rental} payments with unmatched rental_id")

    # 8. Rentals without inventory (film_key = UNKNOWN)
    rent_no_inv = q(f"SELECT COUNT(*) FROM fact_rental WHERE film_key = {UNKNOWN_KEY}")
    record("rentals_without_inventory", "PASS" if rent_no_inv == 0 else "FAIL",
           f"{rent_no_inv} rentals with unresolved inventory/film")

    # 9. Films without categories
    films_no_cat = q("""
        SELECT COUNT(*) FROM dim_film
        WHERE film_key NOT IN (SELECT film_key FROM bridge_film_category)
    """)
    record("films_without_categories", "PASS" if films_no_cat == 0 else "FAIL",
           f"{films_no_cat} films with no category in bridge table")

    # 10. Films without actors
    films_no_actor = q("""
        SELECT COUNT(*) FROM dim_film
        WHERE film_key NOT IN (SELECT film_key FROM bridge_film_actor)
    """)
    record("films_without_actors", "PASS" if films_no_actor == 0 else "FAIL",
           f"{films_no_actor} films with no actor in bridge table")

    # Store checks in warehouse
    conn.executemany(
        "INSERT INTO etl_quality_checks (rule_name, status, detail, checked_at) VALUES (?,?,?,?)",
        [(c["rule_name"], c["status"], c["detail"], c["checked_at"]) for c in checks]
    )
    conn.commit()
    return checks


def export_quality_csv(checks: list[dict], path: str):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["rule_name","status","detail","checked_at"])
        w.writeheader()
        w.writerows(checks)
    print(f"  Quality report → {path}")


def export_summary_json(tables: dict, dw: dict, checks: list[dict], path: str):
    passed = sum(1 for c in checks if c["status"] == "PASS")
    failed = sum(1 for c in checks if c["status"] == "FAIL")
    summary = {
        "run_timestamp": datetime.now().isoformat(timespec="seconds"),
        "source_row_counts": {t: len(rows) for t, rows in tables.items()},
        "warehouse_row_counts": {t: len(rows) for t, rows in dw.items()},
        "quality_checks": {"total": len(checks), "pass": passed, "fail": failed},
        "failed_checks": [c for c in checks if c["status"] == "FAIL"],
    }
    with open(path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    print(f"  Run summary     → {path}")


# ═══════════════════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════════════════

def main():
    print("=" * 60)
    print("Movie Rental Data Warehouse — ETL Pipeline")
    print("=" * 60)

    # 1. Extract
    print("\n[1/5] Extracting from MySQL dump ...")
    tables = parse_sql_dump(SQL_DUMP)
    for t, rows in tables.items():
        print(f"      {t}: {len(rows)} rows")

    # 2. Clean
    print("\n[2/5] Cleaning ...")
    tables = clean(tables)

    # 3. Transform
    print("\n[3/5] Transforming ...")
    dw = transform(tables)
    for t, rows in dw.items():
        print(f"      {t}: {len(rows)} rows")

    # 4. Load
    print(f"\n[4/5] Loading into {DW_DB} ...")
    conn = load(dw, DW_DB)

    # 5. Validate
    print("\n[5/5] Validating ...")
    checks = validate(conn, tables, dw)
    passed = sum(1 for c in checks if c["status"] == "PASS")
    failed = sum(1 for c in checks if c["status"] == "FAIL")
    print(f"      {passed} PASS  |  {failed} FAIL")
    for c in checks:
        icon = "✓" if c["status"] == "PASS" else "✗"
        print(f"      {icon} [{c['status']}] {c['rule_name']}: {c['detail']}")

    export_quality_csv(checks, QUALITY_CSV)
    export_summary_json(tables, dw, checks, SUMMARY_JSON)

    conn.close()
    print("\nETL complete.")
    print("=" * 60)


if __name__ == "__main__":
    main()