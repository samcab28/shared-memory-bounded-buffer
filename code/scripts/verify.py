#!/usr/bin/env python3
"""Cross-check producer/consumer CSV logs (formato en README). Uso:
    verify.py <dir> [--summary sum.csv] [--allow-pending]
Lee <dir>/p*.csv y <dir>/c*.csv. Exit 0 si todo OK, 1 si hay violaciones, 2 si uso/entrada invalida.
Comprueba: duplicados, perdidas, mensajes fantasma, contenido alterado (evento 'corrupt'),
enqueue_seq (unico, consecutivo desde 1, coincide entre insercion y extraccion), dequeue_seq
(unico, consecutivo desde 1), FIFO (extraccion por dequeue_seq respeta enqueue_seq), orden por productor,
registro/retiro de participantes y, con --summary, coherencia con aceptados/extraidos/pendientes."""
import csv, glob, os, sys

HEADER = "role,id,event,t_ns,producer_id,sequence,enqueue_seq,dequeue_seq,occupancy"


def load(d):
    rows = []
    for f in sorted(glob.glob(os.path.join(d, "*.csv"))):
        with open(f, newline="") as fh:
            first = fh.readline().strip()
            if first != HEADER:
                continue  # sum.csv and others
            for r in csv.DictReader(fh, fieldnames=HEADER.split(",")):
                for k in ("id", "t_ns", "producer_id", "sequence", "enqueue_seq", "dequeue_seq", "occupancy"):
                    r[k] = int(r[k])
                r["file"] = os.path.basename(f)
                rows.append(r)
    return rows


def main(argv):
    args = [a for a in argv if not a.startswith("--")]
    summary = argv[argv.index("--summary") + 1] if "--summary" in argv else None
    if summary:
        args.remove(summary)
    if len(args) != 1 or not os.path.isdir(args[0]):
        print(__doc__); return 2
    allow_pending = "--allow-pending" in argv
    rows = load(args[0])
    errs = []
    err = errs.append

    ins, ext = {}, {}
    for r in rows:
        key = (r["producer_id"], r["sequence"])
        if r["event"] == "insert":
            if key in ins: err(f"duplicate insert {key}")
            ins[key] = r
        elif r["event"] == "extract":
            if key in ext: err(f"duplicate extract {key} (delivered twice)")
            ext[key] = r
        elif r["event"] == "corrupt":
            err(f"corrupt payload reported for {key} by {r['file']}")
    if not ins: err("no insert events found")

    for key in ins:
        if key not in ext and not allow_pending: err(f"lost message {key} (inserted, never extracted)")
    for key, r in ext.items():
        if key not in ins: err(f"phantom message {key} (extracted, never inserted)")
        elif ins[key]["enqueue_seq"] != r["enqueue_seq"]: err(f"altered enqueue_seq for {key}")

    enq = sorted(r["enqueue_seq"] for r in ins.values())
    if enq != list(range(1, len(enq) + 1)): err("enqueue_seq not unique/consecutive from 1")
    deq = sorted(r["dequeue_seq"] for r in ext.values())
    if deq != list(range(1, len(deq) + 1)): err("dequeue_seq not unique/consecutive from 1")

    last = 0
    for r in sorted(ext.values(), key=lambda r: r["dequeue_seq"]):  # FIFO by real extraction order
        if r["enqueue_seq"] <= last: err(f"FIFO violation at dequeue_seq {r['dequeue_seq']} (enqueue_seq {r['enqueue_seq']} after {last})")
        last = r["enqueue_seq"]
    per = {}
    for r in sorted(ins.values(), key=lambda r: r["enqueue_seq"]):  # per-producer order = sequence order
        if r["sequence"] <= per.get(r["producer_id"], 0): err(f"producer {r['producer_id']} sequence out of order at enqueue_seq {r['enqueue_seq']}")
        per[r["producer_id"]] = r["sequence"]
    for r in rows:
        if r["event"] in ("insert", "extract") and r["occupancy"] < 0: err("negative occupancy")

    regs = {(r["role"], r["id"]) for r in rows if r["event"] == "register"}
    deregs = {(r["role"], r["id"]) for r in rows if r["event"] == "deregister"}
    for who in sorted(regs - deregs): err(f"{who[0]} {who[1]} registered but never deregistered")

    if summary:
        with open(summary) as fh:
            m = {k: v for k, v in (l.strip().split(",", 1) for l in fh if l.strip() and not l.startswith("#") and "," in l)}
        for k, v in (("accepted", len(ins)), ("extracted", len(ext)), ("pending", len(ins) - len(ext))):
            if m.get(k) != str(v): err(f"summary {k}={m.get(k)} but logs say {v}")

    print(f"verify: {len(ins)} inserted, {len(ext)} extracted, {len(regs)} participants")
    if errs:
        for e in errs[:20]: print("VIOLATION:", e)
        if len(errs) > 20: print(f"... and {len(errs) - 20} more")
        return 1
    print("verify: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
