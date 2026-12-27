#!/usr/bin/env python3
"""The numbers of speed and coverage, which are measured once a week and never fail anything.

    weekly-numbers.py speed RELEASE LAST_LOG NOW_LOG     (dev/run bench)
    weekly-numbers.py coverage PROFILES < cargo-messages (dev/run coverage, in the container)
    weekly-numbers.py history FOLDER                     (weekly-numbers.yml)

The first two print JSON for `history`, and a table for people on standard error. FOLDER has a folder for each
run, whose names sort by date, with the speed.json and coverage.json of that run.
"""

import glob
import json
import re
import statistics
import subprocess
import sys
from pathlib import Path

WEEKS = 8
LEAST_COVERED = 10
CASE = re.compile(r"^\| (?P<case>.+?) *\| +(?P<median>\d+) ms \| +(?P<low>\d+) to +(?P<high>\d+) ms \|$")


def rounds(log):
    """Each case of tests/it/benchmarks.rs, with its median, lowest and highest time in every round."""
    cases, first = {}, ""
    for line in log.splitlines():
        found = CASE.match(line)
        if not found:
            continue
        case = found["case"]
        # "  then nothing to do" belongs to the case before it.
        if case.startswith(" "):
            case = f"{first},{case[1:]}"
        else:
            first = case
        cases.setdefault(case, []).append(tuple(int(found[key]) for key in ("median", "low", "high")))
    return cases


def speed(last, now):
    result = {}
    for case, times in now.items():
        if case not in last:
            continue
        old, new = (statistics.median(median for median, _, _ in side) for side in (last[case], times))
        # Every run of one side was faster than every run of the other.
        apart = max(h for _, _, h in times) < min(l for _, l, _ in last[case]) or max(
            h for _, _, h in last[case]
        ) < min(l for _, l, _ in times)
        result[case] = {"last": old, "now": new, "noise": not apart}
    return result


def percent(old, new):
    return f"{(new - old) / old * 100:+.0f}%" if old else "-"


def speed_table(release, cases):
    yield f"| Case | {release} | now | Change |"
    yield "|---|---:|---:|---:|"
    for case, n in cases.items():
        noise = " (may be noise)" if n["noise"] else ""
        yield f"| {case} | {n['last']:g} ms | {n['now']:g} ms | {percent(n['last'], n['now'])}{noise} |"


def coverage(export, root):
    """The share of lines that ran, of each file under src/ and in all."""
    files, covered, count = {}, 0, 0
    for file in export["data"][0]["files"]:
        name = file["filename"].removeprefix(f"{root}/")
        lines = file["summary"]["lines"]
        if name.startswith("src/") and lines["count"]:
            files[name] = round(lines["covered"] / lines["count"] * 100, 1)
            covered += lines["covered"]
            count += lines["count"]
    return {"total": round(covered / count * 100, 1), "lines": count, "files": files}


def coverage_table(numbers):
    yield f"{numbers['total']}% of {numbers['lines']} lines ran. That isn't how many are checked."
    yield ""
    yield "| Least covered | Lines that ran |"
    yield "|---|---:|"
    for name, share in sorted(numbers["files"].items(), key=lambda file: file[1])[:LEAST_COVERED]:
        yield f"| `{name}` | {share}% |"


def export_profiles(profiles, messages):
    programs = {m["executable"] for m in map(json.loads, messages) if m.get("executable")}
    tools = Path(subprocess.check_output(["rustc", "--print", "target-libdir"], text=True).strip()).parent / "bin"
    merged = f"{profiles}/merged.profdata"
    subprocess.run([tools / "llvm-profdata", "merge", "-sparse", "-o", merged, *glob.glob(f"{profiles}/*.profraw")], check=True)
    objects = [part for program in sorted(programs) for part in ("-object", program)]
    out = subprocess.check_output([tools / "llvm-cov", "export", "-summary-only", f"-instr-profile={merged}", *objects[1:]])
    return json.loads(out)


def history(folder):
    weeks = []
    for week in sorted(Path(folder).iterdir())[-WEEKS:]:
        read = {f.stem: json.loads(f.read_text()) for f in week.glob("*.json")}
        weeks.append((week.name, read.get("speed"), read.get("coverage")))
    if not weeks:
        yield "No numbers yet."
        return
    _, fast, lines = weeks[-1]
    yield "## Speed"
    yield ""
    if fast:
        yield from speed_table(fast["release"], fast["cases"])
        yield ""
        yield "Machines of CI are uneven: only a change that stays for weeks means something."
    else:
        yield "Not measured this time."
    yield ""
    yield "## Coverage"
    yield ""
    if lines:
        yield from coverage_table(lines)
        before = next((c for _, _, c in reversed(weeks[:-1]) if c), None)
        moved = [
            (name, before["files"][name], share)
            for name, share in lines["files"].items()
            if before and name in before["files"] and abs(share - before["files"][name]) >= 1
        ]
        if moved:
            yield ""
            yield "| Changed since the last time | Before | Now |"
            yield "|---|---:|---:|"
            for name, old, new in sorted(moved, key=lambda file: file[2] - file[1]):
                yield f"| `{name}` | {old}% | {new}% |"
    else:
        yield "Not measured this time."
    yield ""
    yield "## The last weeks"
    yield ""
    yield "| Run | Coverage | Slowest case against the release |"
    yield "|---|---:|---|"
    for name, s, c in reversed(weeks):
        slowest = max(s["cases"].items(), key=lambda case: case[1]["now"] / max(case[1]["last"], 1)) if s and s["cases"] else None
        shown = f"{percent(slowest[1]['last'], slowest[1]['now'])} {slowest[0]} ({s['release']})" if slowest else "-"
        yield f"| {name} | {c['total'] if c else '-'}{'%' if c else ''} | {shown} |"


def main(command, *args):
    if command == "history":
        print(*history(args[0]), sep="\n")
        return
    if command == "speed":
        release, last, now = args
        cases = speed(rounds(Path(last).read_text()), rounds(Path(now).read_text()))
        if not cases:
            sys.exit("no times in the logs")
        numbers, table = {"release": release, "cases": cases}, speed_table(release, cases)
    elif command == "coverage":
        numbers = coverage(export_profiles(args[0], sys.stdin), Path.cwd())
        table = coverage_table(numbers)
    else:
        sys.exit(__doc__)
    print(json.dumps(numbers, indent=1))
    print(*table, sep="\n", file=sys.stderr)


if __name__ == "__main__":
    main(*(sys.argv[1:] or [""]))
