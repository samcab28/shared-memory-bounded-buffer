#!/usr/bin/env python3
"""Aggregate an experiment folder produced by run_experiment.sh.
Uso: analyze.py <results/resultado-...>
Escribe runs.csv (una fila por corrida), stats.csv (media y desv. estandar muestral por combinacion),
summary.md (tabla para el informe) y graphs/*.png. Requiere matplotlib (solo para las graficas)."""
import csv, glob, os, re, statistics as st, sys

METRICS = ["throughput_msgs_per_s", "latency_mean_ns", "latency_p95_ns", "wait_space_total_ns",
           "wait_data_total_ns", "lock_total_ns", "close_duration_ns"]
SCEN = {"prod_fast": "Produccion rapida (P 2ms / C 8ms)", "cons_fast": "Consumo rapido (P 8ms / C 2ms)",
        "balanced": "Equilibrado (P 5ms / C 5ms)"}


def read_sum(path):
    m = {}
    with open(path) as fh:
        for line in fh:
            if line.startswith("#") or "," not in line or line.startswith("metric,"):
                continue
            k, v = line.strip().split(",", 1)
            m[k] = float(v)
    return m


def main(out):
    runs = []
    for d in sorted(glob.glob(os.path.join(out, "raw", "cap*_*_rep*"))):
        mt = re.match(r"cap(\d+)_(\w+?)_rep(\d+)$", os.path.basename(d))
        sp = os.path.join(d, "sum.csv")
        if not mt or not os.path.exists(sp):
            print("WARNING: missing summary in", d); continue
        m = read_sum(sp)
        vf = os.path.join(d, "verify.txt")
        verified = ("ok" if "verify: OK" in open(vf).read() else "FAIL") if os.path.exists(vf) else "not-run"
        runs.append({"capacity": int(mt[1]), "scenario": mt[2], "rep": int(mt[3]), "accepted": int(m["accepted"]),
                     "extracted": int(m["extracted"]), "pending": int(m["pending"]), "verify": verified,
                     **{k: m.get(k, 0.0) for k in METRICS}})
    if not runs:
        print("no runs found in", out); return 1
    cols = ["capacity", "scenario", "rep", "accepted", "extracted", "pending", "verify"] + METRICS
    with open(os.path.join(out, "runs.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=cols); w.writeheader(); w.writerows(runs)

    groups = {}
    for r in runs:
        groups.setdefault((r["capacity"], r["scenario"]), []).append(r)
    stats = []
    for (cap, sc), rs in sorted(groups.items()):
        row = {"capacity": cap, "scenario": sc, "n": len(rs)}
        for k in METRICS:
            v = [r[k] for r in rs]
            row[k + "_mean"] = st.mean(v)
            row[k + "_std"] = st.stdev(v) if len(v) > 1 else 0.0
        stats.append(row)
    with open(os.path.join(out, "stats.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(stats[0])); w.writeheader(); w.writerows(stats)

    with open(os.path.join(out, "summary.md"), "w") as fh:
        fh.write("| cap | escenario | n | throughput msg/s (media ± sd) | latencia media ms (± sd) | p95 ms (media) | espera espacio ms | espera datos ms | lock ms |\n|---|---|---|---|---|---|---|---|---|\n")
        for s in stats:
            fh.write(f"| {s['capacity']} | {s['scenario']} | {s['n']} | {s['throughput_msgs_per_s_mean']:.1f} ± {s['throughput_msgs_per_s_std']:.1f} "
                     f"| {s['latency_mean_ns_mean']/1e6:.2f} ± {s['latency_mean_ns_std']/1e6:.2f} | {s['latency_p95_ns_mean']/1e6:.2f} "
                     f"| {s['wait_space_total_ns_mean']/1e6:.0f} | {s['wait_data_total_ns_mean']/1e6:.0f} | {s['lock_total_ns_mean']/1e6:.1f} |\n")
        fh.write("\nwait_* incluye la readquisicion del mutex tras despertar (no es tiempo exclusivo de una causa); p95 viene de un histograma (error <= 1.6%).\n")

    bad = [r for r in runs if r["verify"] == "FAIL" or r["pending"] or r["accepted"] != r["extracted"]]
    if bad: print(f"WARNING: {len(bad)} run(s) failed verification/conservation (see runs.csv)")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed: skipping graphs (pip install matplotlib)"); return 0
    caps = sorted({s["capacity"] for s in stats})
    scs = [s for s in SCEN if any(x["scenario"] == s for x in stats)]
    gd = os.path.join(out, "graphs")
    os.makedirs(gd, exist_ok=True)

    def series(sc, key):
        rows = {s["capacity"]: s for s in stats if s["scenario"] == sc}
        return ([c for c in caps if c in rows], [rows[c][key + "_mean"] for c in caps if c in rows],
                [rows[c][key + "_std"] for c in caps if c in rows])

    def line(fig_name, key, ylabel, title, scale=1.0, extra=None):
        fig, ax = plt.subplots(figsize=(6.4, 4))
        for sc in scs:
            x, y, e = series(sc, key)
            eb = ax.errorbar(range(len(x)), [v / scale for v in y], yerr=[v / scale for v in e], marker="o", capsize=3, label=SCEN[sc])
            if extra:
                _, y95, _ = series(sc, extra)
                ax.plot(range(len(x)), [v / scale for v in y95], linestyle="--", marker="x", alpha=.6, color=eb[0].get_color())
        ax.set_xticks(range(len(caps))); ax.set_xticklabels(caps)
        ax.set_xlabel("capacidad del buffer (mensajes)"); ax.set_ylabel(ylabel); ax.set_title(title); ax.grid(alpha=.3); ax.legend(fontsize=7)
        fig.tight_layout(); fig.savefig(os.path.join(gd, fig_name), dpi=150); plt.close(fig)

    line("throughput_vs_capacity.png", "throughput_msgs_per_s", "throughput (mensajes/s)", "Throughput vs capacidad (media ± sd entre repeticiones)")
    line("latency_vs_capacity.png", "latency_mean_ns", "latencia (ms)", "Latencia inserción→extracción: media (± sd) y p95 (punteado)", 1e6, extra="latency_p95_ns")

    fig, axes = plt.subplots(1, len(scs), figsize=(4.2 * len(scs), 3.8), sharey=True)
    axes = [axes] if len(scs) == 1 else axes
    for ax, sc in zip(axes, scs):
        rows = {s["capacity"]: s for s in stats if s["scenario"] == sc}
        xs = range(len(caps))
        sp = [rows[c]["wait_space_total_ns_mean"] / 1e6 / 1e3 for c in caps if c in rows]
        da = [rows[c]["wait_data_total_ns_mean"] / 1e6 / 1e3 for c in caps if c in rows]
        ax.bar([x - .2 for x in xs], sp, .4, label="productores esperan espacio")
        ax.bar([x + .2 for x in xs], da, .4, label="consumidores esperan datos")
        ax.set_xticks(list(xs)); ax.set_xticklabels(caps); ax.set_xlabel("capacidad"); ax.set_title(SCEN[sc], fontsize=8); ax.grid(alpha=.3, axis="y")
    axes[0].set_ylabel("espera acumulada (s, suma de procesos)"); axes[0].legend(fontsize=7)
    fig.suptitle("Dónde se desplaza la espera según la capacidad", fontsize=10); fig.tight_layout()
    fig.savefig(os.path.join(gd, "waits_vs_capacity.png"), dpi=150); plt.close(fig)
    print("graphs written to", gd)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]) if len(sys.argv) == 2 else print(__doc__) or 2)
