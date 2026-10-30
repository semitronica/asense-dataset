"""One-off export of device ASENSE00000005 to Parquet.

Runs ONCE (02-cost-guardrails.md, last section). For each table it runs a
paginated DynamoDB Query on id = ASENSE00000005 AND time BETWEEN a range,
Limit=100 per page, ReturnConsumedCapacity=TOTAL, and stops at PAGE_CAP pages.
Never Scan, never writes to AWS.

Resume: progress is kept in data/_state.json. A run that died midway carries
on from the last written item's time; finished tables are never read again.
A second full run is refused: delete data/ only with the user's OK.
"""
import json
import shutil
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ddb import DEVICE, client, query_page

TABLES = ["acc", "gyr", "ain", "fft", "data", "env", "connected"]
# Up to the firmware change on 2026-10-28 18:01 UTC: later `data` packets store
# values already in g, which the v2 scaling then multiplies again (firmware bug).
T_FROM, T_TO = 0, 1_793_210_460_000 - 1  # Unix ms, exclusive of 2026-10-28 18:01:00 UTC
PAGE_CAP = 3000          # hard cap per table (300k items); the probe saw <= ~65k
PAGES_PER_PART = 50      # one Parquet part file per 50 pages
MIN_FREE_BYTES = 5 * 1024**3

OUT = Path(__file__).parent / "data"
STATE = OUT / "_state.json"

L = pa.list_(pa.float64())
# Columns of the lake table asense_iot_db.iot_parquet_data
# (asense_api_local/firehose/parquet/glue-table.json), same names and types.
GLUE = [
    ("id", pa.string()), ("time", pa.int64()), ("time_broker", pa.int64()), ("utc", pa.int64()),
    ("seq", pa.int64()), ("scale", pa.float64()), ("scaler", pa.float64()), ("odr", pa.int64()),
    ("axis", pa.int64()), ("tamb", pa.float64()), ("w_s", pa.float64()), ("w_d", pa.float64()),
    ("lat", pa.float64()), ("long", pa.float64()), ("axyz", L), ("gxyz", L), ("ain", L),
    ("fft", L), ("w_s_avg", L),
    ("aavgx", pa.float64()), ("aavgy", pa.float64()), ("aavgz", pa.float64()),
    ("aminx", pa.float64()), ("aminy", pa.float64()), ("aminz", pa.float64()),
    ("amaxx", pa.float64()), ("amaxy", pa.float64()), ("amaxz", pa.float64()),
    ("mx1", pa.float64()), ("mx2", pa.float64()), ("my1", pa.float64()), ("my2", pa.float64()),
    ("mz1", pa.float64()), ("mz2", pa.float64()),
    ("nx1", pa.float64()), ("nx2", pa.float64()), ("ny1", pa.float64()), ("ny2", pa.float64()),
    ("nz1", pa.float64()), ("nz2", pa.float64()),
    ("phi", pa.float64()), ("theta", pa.float64()), ("in_a", pa.float64()), ("in_b", pa.float64()),
]
# Fields stored in DynamoDB that the Glue table lacks.
EXTRA = [
    ("alt", pa.float64()), ("vdd", pa.float64()), ("w_s_max", pa.float64()),
    ("w_d_max", pa.float64()), ("ttl", pa.int64()),
]
# partition_type is the lake's partition key (MQTT topic suffix); extra_json keeps
# any field not listed above, so nothing is lost.
TAIL = [("partition_type", pa.string()), ("extra_json", pa.string())]
SCHEMA = pa.schema(GLUE + EXTRA + TAIL)
KNOWN = {n for n, _ in GLUE + EXTRA} | {"type"}


def coerce(v, typ):
    """Fit a stored value to the column type; a value that doesn't fit becomes null."""
    if v is None:
        return None
    try:
        if typ == pa.float64():
            return float(v)
        if typ == pa.int64():
            i = int(v)
            return i if -2**63 <= i < 2**63 else None
        if typ == L:
            return [float(x) for x in v] if isinstance(v, list) else None
        return str(v)
    except (TypeError, ValueError):
        return None


def to_row(item, table):
    row = {n: coerce(item.get(n), t) for n, t in GLUE + EXTRA}
    row["partition_type"] = item.get("type", table)
    rest = {k: v for k, v in item.items() if k not in KNOWN}
    row["extra_json"] = json.dumps(rest, sort_keys=True) if rest else None
    return row


def load_state():
    return json.loads(STATE.read_text()) if STATE.exists() else {}


def save_state(state):
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=1))
    tmp.replace(STATE)


def write_part(table, part_no, rows):
    d = OUT / table
    d.mkdir(parents=True, exist_ok=True)
    tbl = pa.Table.from_pylist(rows, schema=SCHEMA)
    path = d / f"part-{part_no:05d}.parquet"
    pq.write_table(tbl, path, compression="snappy")
    return path


def export_table(c, table, state):
    st = state[table]
    if st["done"]:
        print(f"{table}: already finished, skipped")
        return
    rows, start_key, pages_here = [], None, 0
    while True:
        if st["pages"] >= PAGE_CAP:
            st["capped"] = True
            break
        items, start_key, rcu = query_page(c, table, st["_from"], T_TO, start_key=start_key)
        st["pages"] += 1
        pages_here += 1
        st["rcu"] += rcu
        save_state(state)
        rows.extend(to_row(i, table) for i in items)
        if items and st["first"] is None:
            st["first"] = items[0]["time"]
        if rows and (pages_here % PAGES_PER_PART == 0 or not start_key):
            flush(table, st, rows)
            save_state(state)
            rows = []
        if not start_key:
            break
    if rows:
        flush(table, st, rows)
    st["done"] = True
    st.pop("_from", None)
    save_state(state)
    print(f"{table}: {st['rows']} items, {st['pages']} pages, {st['rcu']} RCU"
          f"{' (PAGE CAP HIT)' if st['capped'] else ''}")


def flush(table, st, rows):
    free = shutil.disk_usage(Path.home()).free
    if free < MIN_FREE_BYTES:
        sys.exit(f"STOP: only {free / 1024**3:.1f} GB free; nothing more written")
    write_part(table, st["parts"], rows)
    st["parts"] += 1
    st["rows"] += len(rows)
    st["last"] = rows[-1]["time"]
    st["next_from"] = rows[-1]["time"] + 1


def main():
    OUT.mkdir(exist_ok=True)
    state = load_state()
    if state and all(state.get(t, {}).get("done") for t in TABLES):
        sys.exit("Export already complete. A second run needs the user's OK.")
    c = client()
    t0 = time.time()
    for table in TABLES:
        st = state.get(table)
        if st and not st["done"]:
            print(f"{table}: resuming from time {st['next_from']}")
        if table in state:
            if not state[table]["done"]:
                state[table]["_from"] = state[table]["next_from"]
        else:
            export_table_init(state, table)
        save_state(state)
        export_table(c, table, state)
    total = sum(state[t]["rcu"] for t in TABLES)
    print(f"device {DEVICE}: total consumed RCU {total}, {time.time() - t0:.0f} s")
    for t in TABLES:
        s = state[t]
        print(f"  {t:9s} items={s['rows']:>7} pages={s['pages']:>5} rcu={s['rcu']:>8.1f} "
              f"first={s['first']} last={s['last']} capped={s['capped']}")


def export_table_init(state, table):
    state[table] = dict(done=False, rows=0, pages=0, rcu=0.0, parts=0, next_from=T_FROM,
                        first=None, last=None, capped=False, _from=T_FROM)


if __name__ == "__main__":
    main()
