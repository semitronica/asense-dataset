"""Size probe for the ASENSE00000005 export.

Reads ONE page (Limit=100) oldest-first and ONE page newest-first per table,
prints the fields seen, the time span and an item-count estimate.
Read-only: DynamoDB Query on one device id. Never Scan.
"""
import json
import sys

from ddb import client, query_page

TABLES = ["acc", "gyr", "ain", "fft", "data", "env", "connected"]
T_MIN, T_MAX = 0, 4_102_444_800_000  # 1970 .. 2100, Unix ms


def kind(v):
    if isinstance(v, list):
        return "list[%d]" % len(v)
    return type(v).__name__


def main(tables):
    c = client()
    total_rcu = 0.0
    out = {}
    for name in tables:
        old, _, c1 = query_page(c, name, T_MIN, T_MAX, ascending=True)
        new, _, c2 = query_page(c, name, T_MIN, T_MAX, ascending=False)
        total_rcu += c1 + c2
        if not old:
            print(f"{name}: no items (rcu={c1 + c2})")
            out[name] = None
            continue
        fields = {}
        for it in old + new:
            for k, v in it.items():
                fields.setdefault(k, kind(v))
        t0, t1 = old[0]["time"], new[0]["time"]
        nt = [i["time"] for i in new]
        dt = (max(nt) - min(nt)) or 1
        est = int(len(new) / dt * (t1 - t0)) if len(new) == 100 else len(new)
        bytes_per = len(json.dumps(new)) / len(new)
        out[name] = dict(first=t0, last=t1, est_items=est, json_bytes_per_item=int(bytes_per),
                         rcu=c1 + c2, fields=fields, oldest_times=[i["time"] for i in old[:10]])
        print(f"{name}: first={t0} last={t1} newest-page span={dt / 3.6e6:.2f} h "
              f"est_items~{est} json_bytes/item~{bytes_per:.0f} rcu={c1 + c2}")
        print("   fields:", fields)
    print(f"probe consumed RCU total: {total_rcu}")
    with open("data/probe.json", "a") as f:
        json.dump(out, f, indent=1)
        f.write("\n")


if __name__ == "__main__":
    main(sys.argv[1:] or TABLES)
