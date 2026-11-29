#!/usr/bin/env python3
"""Measure a verified replay at the transaction or inclusive JIT boundary."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess


def counter_rows(path):
    decoder = json.JSONDecoder()
    remaining = path.read_text().strip()
    rows = []
    while remaining:
        value, end = decoder.raw_decode(remaining)
        rows.extend(value if isinstance(value, list) else [value])
        remaining = remaining[end:].lstrip(" \n,\t")
    return rows


def measure_jit(args, trial):
    directory = args.output / f"trial-{trial}"
    directory.mkdir()
    command = [
        "setarch", "x86_64", "-R", "taskset", "-c", str(args.cpu),
        str(args.binary), str(args.fixture), "--iterations", str(args.iterations),
        "--batch-size", str(args.batch_size), "--measure-jit", args.measure_jit,
    ]
    if args.record_logs:
        command.append("--record-logs")
    if args.save_jit:
        command.extend(["--jit-output", str(directory / "jit")])
    environment = os.environ.copy()
    environment.pop("SVM_PERF_CONTROL_DIR", None)
    environment["LC_ALL"] = "C"
    process = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=180)
    (directory / "stdout.txt").write_text(process.stdout)
    (directory / "stderr.txt").write_text(process.stderr)
    (directory / "command.json").write_text(json.dumps(command, indent=2))
    process.check_returncode()
    lines = process.stdout.splitlines()
    oracle = next(json.loads(line) for line in lines if line.startswith("{"))
    assert oracle["matched"] and not oracle["mismatches"], oracle
    report = next(json.loads(line.removeprefix("SVM_JIT_BENCH ")) for line in lines if line.startswith("SVM_JIT_BENCH "))
    assert report["program"] == args.measure_jit and report["transactions"] == args.iterations
    measurement = report["measurement"]
    assert measurement["counter_running_fraction"] >= 0.999
    result = {
        "scope": "jit", "trial": trial, "program": args.measure_jit,
        "iterations": args.iterations, "measurement": measurement,
        "probe_overhead": report["probe_overhead"],
    }
    (directory / "result.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result), flush=True)
    return result


def measure(args, trial):
    if args.measure_jit:
        return measure_jit(args, trial)
    directory = args.output / f"trial-{trial}"
    directory.mkdir()
    for name in ("control", "ack"):
        os.mkfifo(directory / name)
    events = ["cycles:u", "instructions:u", "branch-misses:u"]
    events += ["cpu/event=0x64,umask=0x01/u", "cpu/event=0x64,umask=0x08/u"] if args.cache_breakdown else ["cache-misses:u"]
    command = [
        "perf", "stat", "--no-big-num", "--json-output", "--output", str(directory / "perf.json"),
        "--delay=-1", "--control", f"fifo:{directory / 'control'},{directory / 'ack'}",
        "-e", "{" + ",".join(events) + "}", "--", "taskset", "-c", str(args.cpu),
        str(args.binary), str(args.fixture), "--iterations", str(args.iterations),
        "--batch-size", str(args.batch_size),
    ]
    if args.record_logs:
        command.append("--record-logs")
    if args.save_jit:
        command.extend(["--jit-output", str(directory / "jit")])
    environment = os.environ.copy()
    environment.update({"SVM_PERF_CONTROL_DIR": str(directory), "LC_ALL": "C"})
    process = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=180)
    (directory / "stdout.txt").write_text(process.stdout)
    (directory / "stderr.txt").write_text(process.stderr)
    (directory / "command.json").write_text(json.dumps(command, indent=2))
    process.check_returncode()
    benchmark = next(json.loads(line.removeprefix("SVM_BENCH ")) for line in process.stdout.splitlines() if line.startswith("SVM_BENCH "))
    assert benchmark["iterations"] == args.iterations
    counters = {}
    rows = counter_rows(directory / "perf.json")
    for row in rows:
        assert float(row["pcnt-running"]) >= 99.9, f"multiplexed counter: {row}"
        counters[row["event"]] = float(row["counter-value"])
    cycles = counters["cycles:u"]
    instructions = counters["instructions:u"]
    result = {
        "scope": "transaction", "trial": trial, "benchmark": benchmark, "counters": counters,
        "ipc": instructions / cycles,
        "cycles_per_transaction": cycles / args.iterations,
        "instructions_per_transaction": instructions / args.iterations,
        "branch_mpki": counters["branch-misses:u"] * 1000 / instructions,
    }
    if args.cache_breakdown:
        instruction_misses = counters[events[3]]
        data_misses = counters[events[4]]
        result.update({
            "instruction_l2_mpki": instruction_misses * 1000 / instructions,
            "data_l2_mpki": data_misses * 1000 / instructions,
            "cache_mpki": (instruction_misses + data_misses) * 1000 / instructions,
        })
    else:
        result["cache_mpki"] = counters["cache-misses:u"] * 1000 / instructions
    (directory / "result.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result), flush=True)
    return result


def summarize(results):
    if results[0].get("scope", "transaction") == "jit":
        measurements = [result["measurement"] for result in results]
        calls = sum(value["invocations"] for value in measurements)
        cycles = sum(value["counts"]["cycles"] for value in measurements)
        instructions = sum(value["counts"]["instructions"] for value in measurements)
        elapsed = sum(value["ns_per_invocation"] * value["invocations"] for value in measurements)
        return {
            "scope": "jit", "program": results[0]["program"], "trials": len(results),
            "invocations": calls,
            "nested_invocations": sum(value["nested_invocations"] for value in measurements),
            "cycles_per_invocation": cycles / calls,
            "instructions_per_invocation": instructions / calls,
            "ns_per_invocation": elapsed / calls,
            "median_trial_ns_per_invocation": statistics.median(value["ns_per_invocation"] for value in measurements),
            "ipc": instructions / cycles,
            "counter_running_fraction": min(value["counter_running_fraction"] for value in measurements),
        }
    instructions = sum(result["counters"]["instructions:u"] for result in results)
    cycles = sum(result["counters"]["cycles:u"] for result in results)
    iterations = sum(result["benchmark"]["iterations"] for result in results)
    summary = {
        "scope": "transaction", "ipc": instructions / cycles,
        "cycles_per_transaction": cycles / iterations,
        "instructions_per_transaction": instructions / iterations,
        "ns_per_transaction": sum(result["benchmark"]["elapsed_ns"] for result in results) / iterations,
        "median_trial_ns_per_transaction": statistics.median(result["benchmark"]["ns_per_transaction"] for result in results),
        "trials": len(results),
    }
    rates = ["branch_mpki", "cache_mpki"]
    if "instruction_l2_mpki" in results[0]:
        rates += ["instruction_l2_mpki", "data_l2_mpki"]
    for rate in rates:
        summary[rate] = sum(result[rate] * result["counters"]["instructions:u"] for result in results) / instructions
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("dev-bins/target/release-with-debug/examples/replay_transaction"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--iterations", type=int, default=128, help="replays per trial (default: 128 for quick feedback)")
    parser.add_argument("--batch-size", type=int, default=32)
    parser.add_argument("--repeat", type=int, default=1, help="trials (default: 1; increase for confirmation)")
    parser.add_argument("--cpu", type=int, default=18)
    parser.add_argument("--record-logs", action="store_true")
    parser.add_argument("--save-jit", action="store_true", help="save generated program code for each trial")
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument("--measure-jit", metavar="PROGRAM", help="measure inclusive JIT invocations from the replay harness on the Zen 5 benchmark host")
    scope.add_argument("--cache-breakdown", action="store_true", help="Zen 5 L2 instruction/data misses instead of generic cache-misses")
    args = parser.parse_args()
    assert min(args.iterations, args.batch_size, args.repeat) > 0
    args.binary = args.binary.resolve()
    args.fixture = args.fixture.resolve()
    args.output = args.output.resolve()
    fixture = json.loads((args.fixture / "fixture.json").read_text())
    assert fixture["prestate_complete"], "timing requires a complete captured fixture"
    for filename, expected in json.loads((args.fixture / "sha256.json").read_text()).items():
        assert hashlib.sha256((args.fixture / filename).read_bytes()).hexdigest() == expected, filename
    args.output.mkdir(parents=True, exist_ok=False)
    metadata = {
        "binary": str(args.binary), "binary_sha256": hashlib.sha256(args.binary.read_bytes()).hexdigest(),
        "fixture": str(args.fixture), "fixture_sha256": hashlib.sha256((args.fixture / "fixture.json").read_bytes()).hexdigest(),
        "cpu": args.cpu, "iterations": args.iterations, "batch_size": args.batch_size,
        "scope": "jit" if args.measure_jit else "transaction", "program": args.measure_jit,
        "record_logs": args.record_logs, "cache_breakdown": args.cache_breakdown, "save_jit": args.save_jit,
        "lscpu": subprocess.check_output(["lscpu"], text=True),
    }
    (args.output / "metadata.json").write_text(json.dumps(metadata, indent=2))
    results = [measure(args, trial) for trial in range(args.repeat)]
    summary = summarize(results)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps({"summary": summary}), flush=True)


if __name__ == "__main__":
    main()
