"""
main.py - demo and benchmark.

  python main.py                 one explained incident + full benchmark (100 trials per scenario)
  python main.py --trials 30     faster
  python main.py --demo-only
  python main.py --json-out results_new/synth_results.json
"""

import argparse

from evaluate import METHODS, run_all
from log_parser import make_parser
from pipeline import Pipeline, parse_events
from simulator import SERVICES, TOPOLOGY, Simulator


def demo(scenario: str = "clock_skew", seed: int = 3):
    print("=" * 74)
    print(f"DEMO: one '{scenario}' incident (seed {seed})")
    print("=" * 74)
    sim = Simulator(seed)
    events, faults, meta = sim.trial(scenario)
    parse_events(events, make_parser())
    for f in faults:
        print(f"true fault: {f['root']}  ({f['start']:.0f}-{f['end']:.0f} ms)")
    first = {}
    for e in events:
        if f["start"] - 1 <= e["ts"] <= f["end"] + 1 and e["message"].startswith(("Upstream", "Conn", "Redis", "Search")):
            first.setdefault(e["service"], e["ts"])
    print("first error time per affected service (ms):")
    for s, t in sorted(first.items(), key=lambda kv: kv[1]):
        print(f"   {t:9.1f}  {s}")
    for name in ("raw_static", "earliest_static", "alertmanager_like", "proposed"):
        incs = Pipeline(TOPOLOGY, METHODS[name]).run(events, SERVICES, meta["t_start"], meta["t_end"])
        print(f"\n[{name}] -> {len(incs)} alert(s)/incident(s)")
        for inc in incs[:3]:
            print(f"   root cause candidates: {inc.ranking[:3]}  | events: {inc.n_events}  | evidence: {inc.root_template}")
        if len(incs) > 3:
            print(f"   ... and {len(incs) - 3} more")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--trials", type=int, default=100)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--demo-only", action="store_true")
    ap.add_argument("--skip-throughput", action="store_true")
    ap.add_argument("--json-out", default="results_new/synth_results.json",
                    help="Save aggregated synthetic results to JSON (empty string disables)")
    a = ap.parse_args()
    demo()
    if not a.demo_only:
        run_all(a.trials, a.seed, a.skip_throughput, json_out=a.json_out or None)
