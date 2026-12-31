"""Run failure drills against real containers. See docs/_drills.md."""

import argparse
import importlib
import json
import sys
import time
import traceback
from pathlib import Path

from drill import Report, stack

DRILLS = ["kill", "failover", "restore", "readonly", "connections", "clock", "pgbouncer"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("drills", nargs="*", default=DRILLS, metavar="drill",
                        help=f"any of {', '.join(DRILLS)}; all by default")
    parser.add_argument("--json", type=Path, help="write the results to this file")
    args = parser.parse_args()
    if unknown := set(args.drills) - set(DRILLS):
        parser.error(f"unknown drill: {', '.join(unknown)}")

    stack.build_load()
    reports = []
    for name in args.drills:
        print(f"{name}: {importlib.import_module(name).__doc__}", flush=True)
        report = Report(name)
        started = time.monotonic()
        try:
            importlib.import_module(name).drill(report)
        except Exception as error:
            traceback.print_exc()
            report.check(f"drill ran to its end ({type(error).__name__})", False)
        verdict = "PASS" if report.passed else "FAIL"
        print(f"{name}: {verdict}, {time.monotonic() - started:.0f} s\n", flush=True)
        reports.append(report)
    if args.json:
        args.json.write_text(json.dumps(
            [{"drill": r.name, "passed": r.passed, "checks": r.checks, "measured": r.measured}
             for r in reports], indent=1))
    failed = [report.name for report in reports if not report.passed]
    print(f"FAILED: {', '.join(failed)}" if failed else "all drills passed")
    sys.exit(bool(failed))


if __name__ == "__main__":
    main()
