#!/usr/bin/env python3
"""Differential compatibility test runner for Pulse against Redis 8.12.2.

Usage:
  python3 tests/compat/run.py --pulse ./pulse --jobs 8
  python3 tests/compat/run.py --reference --jobs 8
  python3 tests/compat/run.py --pulse ./pulse --family strings --resp 3
  python3 tests/compat/run.py --pulse ./pulse --only set --score
  python3 tests/compat/run.py --pulse ./pulse --fuzz 10 --seed 7
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import queue
import sys
import threading
import time
from dataclasses import asdict, is_dataclass

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import harness  # noqa: E402
from harness import Worker, Case  # noqa: E402
import schema  # noqa: E402


def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="Differential Redis 8.12.2 compatibility tests")
    p.add_argument("--pulse", metavar="BINARY", help="Pulse server binary")
    p.add_argument("--reference", action="store_true",
                   help="run the reference against a second reference")
    p.add_argument("--family", action="append", default=[],
                   help="only run this family (can repeat or comma-separate)")
    p.add_argument("--only", default=None,
                   help="only run cases whose id or command contains TEXT")
    p.add_argument("--resp", choices=["2", "3", "both"], default="both",
                   help="RESP protocol version(s) to test (default: both)")
    p.add_argument("--jobs", type=int, default=8,
                   help="parallel worker threads (default: 8)")
    p.add_argument("--fuzz", type=float, default=None, metavar="SECONDS",
                   help="run seeded random differential fuzzing")
    p.add_argument("--seed", type=int, default=1,
                   help="seed for --fuzz")
    p.add_argument("--score", action="store_true",
                   help="print per-family score and write JSON")
    p.add_argument("--json", default=None,
                   help="path for --score JSON (default: tests/compat/score.json)")
    p.add_argument("--expected", default=None, metavar="FILE",
                   help="fail unless exactly the cases listed in FILE fail")
    args = p.parse_args(argv)
    if not args.reference and not args.pulse:
        p.error("--pulse BINARY is required unless --reference is used")
    if args.jobs < 1:
        p.error("--jobs must be >= 1")
    return args


def load_all_cases():
    auto_by_family, all_names, family_commands = schema.build_auto_cases()
    cases = []
    for fam, cs in auto_by_family.items():
        cases.extend(cs)
    import cases as cases_pkg
    hand = cases_pkg.load_hand_cases()
    cases.extend(hand)
    # Validate uniqueness and command names.
    seen = set()
    for c in cases:
        if c.id in seen:
            raise RuntimeError(f"duplicate case id {c.id!r}")
        seen.add(c.id)
        if c.command not in all_names:
            raise RuntimeError(
                f"case {c.id} names unknown command {c.command!r}")
    return cases, all_names, family_commands


def parse_family_filters(values):
    out = set()
    for v in values:
        for part in v.split(","):
            part = part.strip().lower()
            if part:
                out.add(part)
    return out


def select_cases(cases, families, only):
    selected = []
    for c in cases:
        if families and c.family.lower() not in families:
            continue
        if only:
            needle = only.lower()
            if needle not in c.id.lower() and needle not in c.command.lower():
                continue
        selected.append(c)
    return selected


def run_mode(cases, target_cfg, ref_cfg, resp_ver, jobs):
    results = []
    lock = threading.Lock()
    q = queue.Queue()
    for c in cases:
        q.put(c)

    def worker_thread():
        w = None
        try:
            w = Worker(target_cfg, ref_cfg, resp_ver)
            while True:
                try:
                    case = q.get_nowait()
                except queue.Empty:
                    break
                try:
                    res = w.execute(case)
                except Exception as e:
                    res = harness.Result(
                        case.id, case.family, case.command, resp_ver,
                        "error", 0.0, f"worker exception: {type(e).__name__}: {e}",
                    )
                with lock:
                    results.append(res)
        finally:
            if w is not None:
                w.close()

    nthreads = max(1, min(jobs, len(cases)))
    threads = [threading.Thread(target=worker_thread, daemon=True)
               for _ in range(nthreads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return results


def print_result_failure(r):
    lines = []
    lines.append(f"FAIL [{r.case_id}] resp{r.resp} command={r.command} "
                 f"({r.duration * 1000:.1f}ms)")
    if r.message:
        lines.append(f"  message: {r.message}")
    if r.history:
        lines.append("  history (commands needed to reproduce):")
        for i, h in enumerate(r.history, 1):
            lines.append(f"    {i:3d}. {h}")
    if r.target_reply is not None:
        lines.append(f"  target reply:    {harness._show(r.target_reply, 500)}")
    if r.reference_reply is not None:
        lines.append(f"  reference reply: {harness._show(r.reference_reply, 500)}")
    if r.target_reply is not None and r.reference_reply is not None:
        lines.append(f"  first difference: "
                     f"{harness.first_diff(r.target_reply, r.reference_reply)}")
    if r.diff:
        lines.append(f"  comparator detail: {r.diff}")
    if r.comparator:
        lines.append(f"  comparator: {r.comparator}")
    print("\n".join(lines))


def compute_score(results, all_names, family_commands, selected_families,
                  selected_cases, resp_label, only_used=False):
    selected_cmds = {c.command for c in selected_cases}
    if selected_families:
        allowed_cmds = set()
        for fam in selected_families:
            allowed_cmds.update(family_commands.get(fam, []))
    else:
        allowed_cmds = set(all_names)
    if only_used:
        allowed_cmds &= selected_cmds
    results_by_cmd = {}
    results_by_fam = {}
    for r in results:
        results_by_cmd.setdefault(r.command, []).append(r)
        results_by_fam.setdefault(r.family, []).append(r)
    all_fams = sorted(set(family_commands.keys()) |
                      {r.family for r in results})
    if selected_families:
        all_fams = [f for f in all_fams if f in selected_families]
    total_cmd_pass = 0
    total_cmd = 0
    total_case_pass = 0
    total_case = 0
    fam_out = {}
    for fam in all_fams:
        cmds = set(family_commands.get(fam, [])) & allowed_cmds
        cmd_pass = 0
        failing = []
        for cmd in sorted(cmds):
            rs = results_by_cmd.get(cmd, [])
            if rs and all(x.status == "pass" for x in rs):
                cmd_pass += 1
            else:
                failing.append(cmd)
        fam_results = results_by_fam.get(fam, [])
        case_pass = sum(1 for x in fam_results if x.status == "pass")
        fam_out[fam] = {
            "commands_passing": cmd_pass,
            "commands_total": len(cmds),
            "cases_passing": case_pass,
            "cases_total": len(fam_results),
            "commands_failing": failing,
        }
        total_cmd_pass += cmd_pass
        total_cmd += len(cmds)
        total_case_pass += case_pass
        total_case += len(fam_results)
    commands_without_cases = sorted(
        c for c in allowed_cmds
        if not any(r.command == c for r in results))
    out = {
        "resp": resp_label,
        "families": fam_out,
        "total": {
            "commands_passing": total_cmd_pass,
            "commands_total": total_cmd,
            "cases_passing": total_case_pass,
            "cases_total": total_case,
        },
        "commands_without_cases": commands_without_cases,
    }
    return out


def print_score(score, elapsed):
    print("\nCompatibility score (RESP %s):" % score["resp"])
    print(f"{'family':<16} {'commands':>16} {'cases':>16}")
    for fam in sorted(score["families"]):
        s = score["families"][fam]
        cmd_pct = (100.0 * s["commands_passing"] / s["commands_total"]
                   if s["commands_total"] else 0.0)
        case_pct = (100.0 * s["cases_passing"] / s["cases_total"]
                    if s["cases_total"] else 0.0)
        print(f"{fam:<16} {s['commands_passing']:>7}/{s['commands_total']:<8}"
              f" {s['cases_passing']:>7}/{s['cases_total']:<8}"
              f"  {cmd_pct:5.1f}% cmd  {case_pct:5.1f}% case")
    t = score["total"]
    cmd_pct = 100.0 * t["commands_passing"] / t["commands_total"] if t["commands_total"] else 0.0
    case_pct = 100.0 * t["cases_passing"] / t["cases_total"] if t["cases_total"] else 0.0
    print(f"{'TOTAL':<16} {t['commands_passing']:>7}/{t['commands_total']:<8}"
          f" {t['cases_passing']:>7}/{t['cases_total']:<8}"
          f"  {cmd_pct:5.1f}% cmd  {case_pct:5.1f}% case")
    if score["commands_without_cases"]:
        print("commands without any case:", ", ".join(
            score["commands_without_cases"]))
    print(f"elapsed: {elapsed:.2f}s")


def main(argv=None):
    args = parse_args(argv)
    t0 = time.monotonic()
    redis8 = schema.find_redis8()
    if args.reference:
        target_cfg = {"kind": "redis",
                      "binary": os.path.join(redis8, "redis-server")}
        ref_cfg = dict(target_cfg)
    else:
        pulse = os.path.abspath(args.pulse)
        if not os.path.isfile(pulse):
            raise SystemExit(f"pulse binary not found: {pulse}")
        target_cfg = {"kind": "pulse", "binary": pulse}
        ref_cfg = {"kind": "redis",
                   "binary": os.path.join(redis8, "redis-server")}

    cases, all_names, family_commands = load_all_cases()
    families = parse_family_filters(args.family)
    known_families = set(c.family for c in cases)
    if families:
        unknown = families - known_families
        if unknown:
            raise SystemExit(f"unknown family: {', '.join(sorted(unknown))} "
                             f"(known: {', '.join(sorted(known_families))})")

    if args.fuzz is not None:
        import fuzz as fuzz_mod
        return fuzz_mod.run_fuzz(
            args, cases, all_names, family_commands,
            target_cfg, ref_cfg, families)

    selected = select_cases(cases, families, args.only)
    if not selected:
        raise SystemExit("no cases selected")
    if args.resp == "both":
        resp_modes = [2, 3]
    else:
        resp_modes = [int(args.resp)]

    all_results = []
    for rv in resp_modes:
        t_mode = time.monotonic()
        results = run_mode(selected, target_cfg, ref_cfg, rv, args.jobs)
        results.sort(key=lambda r: (r.family, r.case_id))
        all_results.extend(results)
        fails = [r for r in results if r.status != "pass"]
        print(f"RESP{rv}: {len(results) - len(fails)} passed, "
              f"{len(fails)} failed/error in {time.monotonic() - t_mode:.2f}s")
        for r in fails:
            print_result_failure(r)

    elapsed = time.monotonic() - t0
    total = len(all_results)
    passed = sum(1 for r in all_results if r.status == "pass")
    failed = total - passed
    print(f"\nTOTAL: {passed}/{total} passed, {failed} failed/error, "
          f"elapsed {elapsed:.2f}s")

    score = None
    if args.score:
        score = compute_score(
            all_results, all_names, family_commands, families,
            selected, args.resp, only_used=bool(args.only))
        score["target"] = "reference" if args.reference else target_cfg["binary"]
        score["elapsed_seconds"] = round(elapsed, 3)
        score["results"] = {
            "passed": passed,
            "failed": failed,
            "total": total,
        }
        print_score(score, elapsed)
        json_path = args.json or os.path.join(HERE, "score.json")
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(score, f, indent=2, sort_keys=True)
            f.write("\n")
        print(f"score written to {json_path}")

    if args.expected:
        with open(args.expected, encoding="utf-8") as f:
            known = {l.strip() for l in f if l.strip() and l[0] != "#"}
        expected = {(c.id, rv) for c in selected for rv in resp_modes if c.id in known}
        failing = {(r.case_id, r.resp) for r in all_results if r.status != "pass"}
        gone = known - {c.id for c in cases}
        for case_id, rv in sorted(failing - expected):
            print(f"NEW FAILURE {case_id} (RESP{rv})")
        for case_id, rv in sorted(expected - failing):
            print(f"NOW PASSES {case_id} (RESP{rv}): take it out of {args.expected}")
        for case_id in sorted(gone):
            print(f"NO SUCH CASE {case_id}: take it out of {args.expected}")
        return 0 if failing == expected and not gone else 1

    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
