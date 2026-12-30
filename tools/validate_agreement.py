#!/usr/bin/env python3
"""Check milestone 3 output files written by tools/stress.py.

Reads LOG_DIR/proc01.config, proc01.output, proc02.config, proc02.output, ...
Line i of an output file is the decision for line i of the proposals in the config.

A stress run may kill processes early. An output with fewer decisions than proposals
is reported and is not a failure, because finite logs cannot establish termination (LA3).
Failures are bad lines, more decisions than proposals, and violations of:
  validity (LA1):    own proposal <= decision <= union of all proposals for the slot
  consistency (LA2): any two decisions for the same slot are comparable
"""

import glob
import os
import re
import sys

DECISION_LINE = re.compile(r"[0-9]+( [0-9]+)*\n")
MAX_ERRORS_SHOWN = 20


def read_proposals(path):
    with open(path, "r", encoding="utf-8") as handle:
        count = int(handle.readline().split()[0])
        proposals = [frozenset(map(int, line.split())) for line in handle]
    if len(proposals) != count:
        raise ValueError("{} announces {} proposals, has {}".format(path, count, len(proposals)))
    return proposals


def read_decisions(path, errors):
    decisions = []
    with open(path, "r", encoding="utf-8", newline="") as handle:
        for index, line in enumerate(handle, start=1):
            if DECISION_LINE.fullmatch(line) is None:
                errors.append("{}:{} malformed line {!r}".format(path, index, line[:80]))
                decisions.append(None)
                continue
            values = line.split()
            decision = frozenset(map(int, values))
            if len(decision) != len(values):
                errors.append("{}:{} contains a value twice".format(path, index))
            decisions.append(decision)
    return decisions


def check_slot(slot, proposals, decisions, errors):
    union = frozenset().union(*(proposals[pid][slot - 1] for pid in proposals))
    decided = []
    for pid, lines in decisions.items():
        if slot > len(lines) or lines[slot - 1] is None:
            continue
        decision = lines[slot - 1]
        if not proposals[pid][slot - 1] <= decision:
            errors.append("slot {}: process {} decided without its own proposal".format(slot, pid))
        if not decision <= union:
            errors.append("slot {}: process {} decided a value nobody proposed".format(slot, pid))
        decided.append((len(decision), pid, decision))

    # Sorted by size, all pairs are comparable exactly when each neighbouring pair is.
    decided.sort(key=lambda entry: entry[:2])
    for (_, pid_a, a), (_, pid_b, b) in zip(decided, decided[1:]):
        if not a <= b:
            errors.append("slot {}: decisions of processes {} and {} are not comparable".format(slot, pid_a, pid_b))


def main():
    if len(sys.argv) != 2 or not os.path.isdir(sys.argv[1]):
        print("usage: validate_agreement.py LOG_DIR", file=sys.stderr)
        return 2

    log_dir = sys.argv[1]
    errors = []
    proposals = {}
    decisions = {}
    for config in sorted(glob.glob(os.path.join(log_dir, "proc*.config"))):
        name = os.path.basename(config)[: -len(".config")]
        pid = int(name[len("proc"):])
        output = os.path.join(log_dir, name + ".output")
        proposals[pid] = read_proposals(config)
        if not os.path.isfile(output):
            errors.append("missing output file {}".format(output))
            continue
        decisions[pid] = read_decisions(output, errors)
    if not proposals:
        print("no proc*.config files in {}".format(log_dir), file=sys.stderr)
        return 2

    total = len(next(iter(proposals.values())))
    print("config: p={} processes={}".format(total, len(proposals)))
    for pid, lines in decisions.items():
        print("process {}: decided {} of {}".format(pid, len(lines), total))
        if len(lines) > total:
            errors.append("process {} logged more decisions than proposals".format(pid))
    for slot in range(1, total + 1):
        check_slot(slot, proposals, decisions, errors)

    if errors:
        print("FAILED: {} error(s)".format(len(errors)))
        for error in errors[:MAX_ERRORS_SHOWN]:
            print("  " + error)
        return 1
    if all(len(lines) == total for lines in decisions.values()):
        print("OK: all configured decisions observed")
    else:
        print("OK: no violations, but some processes did not decide everything")
    return 0


if __name__ == "__main__":
    sys.exit(main())
