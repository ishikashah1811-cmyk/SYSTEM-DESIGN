"""Runs the benchmarks (README M9): every scenario in scenarios.json, once in
each ABR mode, recorded by the browser.

Before you start, from the streamlab folder:
  1. python game/game.py            leave it alone: after 5s it flies itself
  2. go run ./cmd/server            with --netsim below: add -netsim "loss=0"
  3. open http://localhost:8080/?bench=1 in Chrome and keep that tab in front

Then, in another terminal:
  python bench/run_benchmark.py              you set Clumsy; it says what to set
  python bench/run_benchmark.py --netsim     the server's simulator sets it
  python bench/run_benchmark.py --only loss3 --seconds 30

Every run starts the same way: a clean network, the mode's first tier with a
fresh stream, WARMUP seconds to settle, then the scenario's network and the
recording. With Clumsy you click its Stop and Start buttons when asked.

Each run is saved as bench/results/<scenario>_<mode>.csv (one row a second,
written by the server), and the list of runs as bench/results/runs.json.
plot.py turns them into graphs.
"""
import argparse
import csv
import io
import json
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
WARMUP = 5  # seconds of clean network before each recording
NAME_OK = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-.")


def load_scenarios(path):
    """Reads scenarios.json and checks it."""
    with open(path, encoding="utf-8") as f:
        cfg = json.load(f)
    names = set()
    for s in cfg["scenarios"]:
        name = s["name"]
        # "_" separates the scenario from the mode in file names.
        if not name or not set(name) <= NAME_OK or name in names:
            raise ValueError(f"scenario name {name!r}: letters, digits, '-' and '.', each name once")
        names.add(name)
        for key in ("loss_pct", "rtt_ms", "rate_kbps"):
            if s.get(key, 0) < 0:
                raise ValueError(f"scenario {name}: {key} below 0")
    return cfg


def run_name(scenario, mode):
    """loss3 + fixed:high -> loss3_fixed-high, the run's file name."""
    return f"{scenario['name']}_{mode.replace(':', '-')}"


def netsim_setting(s):
    """The server's /netsim form for scenario s. The delay is on the
    server's sent packets, so it adds that much to the round trip."""
    return {"loss": s.get("loss_pct", 0), "delay": f"{s.get('rtt_ms', 0)}ms", "rate": s.get("rate_kbps", 0)}


def clumsy_steps(s):
    """What to set in Clumsy for scenario s. Its lag applies to both
    directions, so half the round trip each way adds the whole round trip."""
    steps = []
    if s.get("rtt_ms"):
        steps.append(f"Lag: on, Delay {s['rtt_ms'] // 2} ms (the overlay's RTT should grow by about {s['rtt_ms']} ms)")
    if s.get("loss_pct"):
        steps.append(f"Drop: on, Chance {s['loss_pct']}%")
    if s.get("rate_kbps"):
        steps.append(f"Bandwidth: on, Limit {s['rate_kbps'] // 8} KB/s")
    return steps or ["nothing: stop Clumsy (or untick every function)"]


def summarize(text):
    """A few numbers from a run's CSV, for the progress line."""
    rows = list(csv.DictReader(io.StringIO(text)))

    def nums(key):
        return [float(r[key]) for r in rows if r.get(key) not in (None, "")]

    kbps, probes = nums("kbps"), nums("probe_ms")
    stall_ms = nums("stall_ms")
    tiers = []
    for r in rows:
        if r["tier"] and (not tiers or tiers[-1] != r["tier"]):
            tiers.append(r["tier"])
    p95 = statistics.quantiles(probes, n=20)[-1] if len(probes) >= 2 else (probes[0] if probes else None)
    return {
        "rows": len(rows),
        "kbps": statistics.mean(kbps) if kbps else 0,
        "stalls": int(sum(nums("stalls"))),
        "stall_s": sum(stall_ms) / 1000,
        "stall_pct": 100 * sum(stall_ms) / (1000 * len(stall_ms)) if stall_ms else 0,
        "probe_p95_ms": p95,
        "tiers": tiers,
    }


class Server:
    def __init__(self, url):
        self.url = url.rstrip("/")

    def request(self, path, form=None):
        data = urllib.parse.urlencode(form).encode() if form is not None else None
        try:
            with urllib.request.urlopen(self.url + path, data=data, timeout=15) as resp:
                return resp.status, resp.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()

    def result(self, name):
        code, body = self.request("/bench/result?name=" + urllib.parse.quote(name))
        return body if code == 200 else None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0],
                                     formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    parser.add_argument("--server", default="http://127.0.0.1:8080")
    parser.add_argument("--scenarios", default=HERE / "scenarios.json", type=Path)
    parser.add_argument("--netsim", action="store_true", help="set the network with the server's simulator, not Clumsy")
    parser.add_argument("--only", nargs="+", metavar="SCENARIO", help="run just these scenarios")
    parser.add_argument("--modes", nargs="+", help="override the modes in scenarios.json")
    parser.add_argument("--seconds", type=int, help="override the run length in scenarios.json")
    parser.add_argument("--results", default=HERE / "results", type=Path, help="where runs.json goes (the server saves the CSVs: -benchdir)")
    args = parser.parse_args(argv)

    cfg = load_scenarios(args.scenarios)
    scenarios = [s for s in cfg["scenarios"] if not args.only or s["name"] in args.only]
    if args.only and len(scenarios) != len(args.only):
        known = ", ".join(s["name"] for s in cfg["scenarios"])
        sys.exit(f"unknown scenario in {args.only}; there are: {known}")
    modes = args.modes or cfg["modes"]
    seconds = args.seconds or cfg["seconds"]
    server = Server(args.server)

    try:
        server.request("/bench/result?name=ping")
    except OSError as e:
        sys.exit(f"cannot reach the server at {args.server} ({e}): is it running?")
    if args.netsim:
        code, body = server.request("/netsim")
        if code != 200:
            sys.exit("the server has no network simulator: start it with -netsim \"loss=0\"")

    results_dir = args.results
    results_dir.mkdir(parents=True, exist_ok=True)
    runs_file = results_dir / "runs.json"
    runs = json.loads(runs_file.read_text()) if runs_file.exists() else {}
    total = len(scenarios) * len(modes)
    print(f"{total} runs of {seconds}s, about {total * (seconds + WARMUP + 4) // 60 + 1} minutes")

    done = 0
    def set_network(s, clean):
        """Sets the network to scenario s (or clean), and says what it is."""
        if args.netsim:
            code, body = server.request("/netsim", {"loss": 0} if clean else netsim_setting(s))
            if code != 200:
                sys.exit(f"setting the network: {code} {body}")
            return body.strip()
        impaired = any(s.get(k) for k in ("loss_pct", "rtt_ms", "rate_kbps"))
        if impaired:
            input(f"  Clumsy: press {'Stop' if clean else 'Start'}, then Enter... ")
        return "Clumsy: " + "; ".join(clumsy_steps(s))

    for s in scenarios:
        print(f"\n== {s['name']}: {s.get('label', '')}")
        if not args.netsim:
            print("Set up Clumsy for this scenario, but do not start it yet")
            print("  (filter: udp.SrcPort == 50000 or udp.DstPort == 50000; Inbound and Outbound ticked):")
            for step in clumsy_steps(s):
                print("   ", step)

        for mode in modes:
            name = run_name(s, mode)
            set_network(s, clean=True)
            code, body = server.request("/bench/mode", {"mode": mode})
            if code != 200:
                sys.exit(f"setting the mode for {name}: {code} {body.strip()}")
            time.sleep(WARMUP)
            network = set_network(s, clean=False)
            code, body = server.request("/bench/start", {"name": name, "seconds": seconds})
            if code != 200:
                sys.exit(f"starting {name}: {code} {body.strip()}")
            print(f"{name}: recording {seconds}s ...", end="", flush=True)
            time.sleep(seconds + 1)
            text = None
            for _ in range(20):  # the page sends it when its time is up
                text = server.result(name)
                if text:
                    break
                time.sleep(1)
            if not text:
                sys.exit(f"\nno result for {name}: is http://localhost:8080/?bench=1 open, in front?")
            sm = summarize(text)
            p95 = f"{sm['probe_p95_ms']:.0f} ms" if sm["probe_p95_ms"] is not None else "-"
            print(f" {sm['kbps']:.0f} kbps, stalled {sm['stall_s']:.1f}s ({sm['stall_pct']:.0f}%, {sm['stalls']} stalls), "
                  f"input-to-photon p95 {p95}, tiers {' > '.join(sm['tiers'])}")
            runs[name] = {"scenario": s["name"], "label": s.get("label", s["name"]), "mode": mode,
                          "seconds": seconds, "network": network, "netsim": args.netsim,
                          "finished": time.strftime("%Y-%m-%d %H:%M:%S")}
            runs_file.write_text(json.dumps(runs, indent=2) + "\n")
            done += 1

    if args.netsim:
        server.request("/netsim", {"loss": 0})
        print("\nnetwork back to clean")
    else:
        print("\nYou can stop Clumsy now.")
    server.request("/bench/mode", {"mode": "adaptive"})
    print(f"{done} runs saved in {results_dir}. Next: python bench/plot.py")


if __name__ == "__main__":
    main()
