#!/usr/bin/env python3
"""Check milestone 2 FIFO uniform reliable broadcast logs written by tools/stress.py.

Reads LOG_DIR/config, LOG_DIR/hosts, and LOG_DIR/proc01.output, proc02.output, ...
The config line is a positive integer m (at least 1). Every process broadcasts
messages 1..m. It logs "b N" for its own broadcast N and "d S N" when it
delivers message N originally broadcast by process S, including its own.

Failures are a bad line, a partial line, an empty line, an id outside 1..n, a
seq outside 1..m, a "b" sequence that leaves 1,2,3,..., a duplicate delivery,
a delivery of (S, k) past S's validated broadcast prefix (the leading run of
"b 1", "b 2", ... up to the first bad broadcast), a process delivering its own
message k before "b k" appears in that same file, and a delivery that is not
the next expected seq from that sender. After one out-of-order delivery the
expected seq jumps to just after it, so one gap is one failure. A file that
cannot be read is a single failure and is not treated as zero broadcasts.

A stress run may stop or kill a process at any time. A broadcast prefix shorter
than m, a delivery prefix shorter than what that sender actually logged, or one
process delivering (S, k) while another has not, is reported and is not a
failure. Finite logs cannot establish validity, agreement, or uniform agreement.
"""

import os
import re
import sys

B_LINE = re.compile(r"b ([1-9][0-9]{0,9})", re.ASCII)
D_LINE = re.compile(r"d ([1-9][0-9]{0,9}) ([1-9][0-9]{0,9})", re.ASCII)
CONFIG_LINE = re.compile(r"[1-9][0-9]{0,9}", re.ASCII)
HOST_LINE = re.compile(r"([1-9][0-9]{0,9}) ([!-~]+) ([0-9]+)", re.ASCII)
SHOW_LIMIT = 60
LIST_LIMIT = 5


def fail(errors, message):
    errors.append(message)


def show_line(text):
    if len(text) <= SHOW_LIMIT:
        return "{!r}".format(text)
    return "{!r}... ({} characters)".format(text[:SHOW_LIMIT], len(text))


def safe_int(text):
    try:
        return int(text)
    except (TypeError, ValueError):
        return None


def open_text(path, errors):
    try:
        return open(path, "r", encoding="utf-8", newline="")
    except (OSError, UnicodeError) as exc:
        fail(errors, "cannot read {}: {}".format(path, exc))
        return None


def parse_line(raw):
    has_newline = raw.endswith("\n")
    text = raw[:-1] if has_newline else raw
    b_match = B_LINE.fullmatch(text)
    d_match = D_LINE.fullmatch(text)
    if not has_newline:
        if b_match is not None or d_match is not None:
            return ("partial-valid", text)
        return ("partial-bad", text)
    if text == "":
        return ("empty", text)
    if b_match is not None:
        seq = safe_int(b_match.group(1))
        if seq is None:
            return ("bad", text)
        return ("b", seq)
    if d_match is not None:
        sender = safe_int(d_match.group(1))
        seq = safe_int(d_match.group(2))
        if sender is None or seq is None:
            return ("bad", text)
        return ("d", sender, seq)
    return ("bad", text)


def report_format(path, index, parsed, errors):
    kind = parsed[0]
    where = "{}:{}".format(path, index)
    if kind == "partial-valid":
        fail(errors, "{} does not end with a Unix newline".format(where))
        return True
    if kind == "partial-bad" or kind == "bad":
        fail(errors, "{} line must look like 'b 12' or 'd 2 12', got {}".format(
            where, show_line(parsed[1])))
        return True
    if kind == "empty":
        fail(errors, "{} empty line".format(where))
        return True
    return False


class SenderState(object):
    def __init__(self):
        self.expected = 1
        self.prefix = 0
        self.extra = set()

    def already(self, seq):
        return seq <= self.prefix or seq in self.extra

    def remember(self, seq):
        if seq > self.prefix:
            self.extra.add(seq)

    def accept_expected(self):
        seq = self.expected
        if seq == self.prefix + 1:
            self.prefix = seq
            if seq in self.extra:
                self.extra.discard(seq)
        else:
            self.extra.add(seq)
        self.expected = seq + 1

    def resync(self, seq):
        self.extra.add(seq)
        self.expected = seq + 1


class OwnBroadcasts(object):
    def __init__(self):
        self.next_seq = 1
        self.extra = set()

    def add(self, seq):
        if seq == self.next_seq:
            self.next_seq += 1
        else:
            self.extra.add(seq)

    def contains(self, seq):
        return seq < self.next_seq or seq in self.extra


def load_config(log_dir, errors):
    path = os.path.join(log_dir, "config")
    handle = open_text(path, errors)
    if handle is None:
        return None
    lines = []
    try:
        for index, raw in enumerate(handle, start=1):
            has_newline = raw.endswith("\n")
            text = raw[:-1] if has_newline else raw
            lines.append((index, text, has_newline))
    except (OSError, UnicodeError) as exc:
        fail(errors, "cannot read {}: {}".format(path, exc))
        return None
    finally:
        handle.close()

    if len(lines) != 1:
        if not lines:
            fail(errors, "config is empty")
        else:
            fail(errors, "config must be a single line 'm', got {} lines".format(len(lines)))
        return None

    index, text, has_newline = lines[0]
    if not has_newline and CONFIG_LINE.fullmatch(text) is not None:
        fail(errors, "{}:{} does not end with a Unix newline".format(path, index))
        return None
    messages = safe_int(text) if CONFIG_LINE.fullmatch(text) is not None else None
    if messages is None or messages < 1:
        fail(errors, "config must be a positive integer m, got {}".format(show_line(text)))
        return None
    return messages


def exact_id_set(ids):
    count = len(ids)
    if count == 0 or len(set(ids)) != count:
        return False
    return set(ids) == set(range(1, count + 1))


def load_process_ids(log_dir, errors):
    path = os.path.join(log_dir, "hosts")
    handle = open_text(path, errors)
    if handle is None:
        return None
    ids = []
    broken = False
    try:
        for index, raw in enumerate(handle, start=1):
            has_newline = raw.endswith("\n")
            text = raw[:-1] if has_newline else raw
            match = HOST_LINE.fullmatch(text) if has_newline else None
            if match is None:
                fail(errors, "hosts:{} expected 'id ip port', got {}".format(index, show_line(text)))
                broken = True
                continue
            process_id = safe_int(match.group(1))
            if process_id is None:
                fail(errors, "hosts:{} id is not an integer: {}".format(index, show_line(match.group(1))))
                broken = True
                continue
            if process_id in ids:
                fail(errors, "hosts:{} duplicate process id {}".format(index, process_id))
            ids.append(process_id)
    except (OSError, UnicodeError) as exc:
        fail(errors, "cannot read {}: {}".format(path, exc))
        return None
    finally:
        handle.close()

    ids_ok = exact_id_set(ids)
    if broken or not ids_ok:
        if not ids:
            fail(errors, "hosts file has no process IDs")
        elif not ids_ok:
            fail(errors, "hosts IDs must be 1..{} exactly once".format(len(ids)))
        return None
    return ids


def output_path(log_dir, process_id):
    return os.path.join(log_dir, "proc{:02d}.output".format(process_id))


def scan_broadcasts(path, messages, errors):
    handle = open_text(path, errors)
    if handle is None:
        return 0, False
    prefix = 0
    stopped = False
    ok = True
    try:
        for index, raw in enumerate(handle, start=1):
            parsed = parse_line(raw)
            if report_format(path, index, parsed, errors):
                continue
            if parsed[0] != "b" or stopped:
                continue
            seq = parsed[1]
            where = "{}:{}".format(path, index)
            if seq > messages:
                fail(errors, "{} sequence {} is outside 1..{}".format(where, seq, messages))
                stopped = True
            elif seq != prefix + 1:
                fail(errors, "{} expected 'b {}', got 'b {}'".format(where, prefix + 1, seq))
                stopped = True
            else:
                prefix = seq
    except (OSError, UnicodeError) as exc:
        fail(errors, "cannot read {}: {}".format(path, exc))
        ok = False
    finally:
        handle.close()
    if not ok:
        return 0, False
    return prefix, True


def check_delivery(where, sender, seq, process_id, messages, id_count, b_prefix,
                   readable, states, own, errors):
    if sender not in states:
        fail(errors, "{} sender {} is outside 1..{}".format(where, sender, id_count))
        return
    state = states[sender]
    if state.already(seq):
        fail(errors, "{} duplicate delivery of {} {}".format(where, sender, seq))
        return
    if seq > messages:
        fail(errors, "{} sequence {} is outside 1..{}".format(where, seq, messages))
        state.remember(seq)
        return
    if readable[sender] and seq > b_prefix[sender]:
        fail(errors, "{} delivered {} {} but sender {} logged only b 1..{}".format(
            where, sender, seq, sender, b_prefix[sender]))
    if sender == process_id and not own.contains(seq):
        fail(errors, "{} delivered own message {} before logging b {}".format(where, seq, seq))
    if seq != state.expected:
        fail(errors, "{} deliveries from sender {} must be 1,2,3,... in order, expected {}, got {}".format(
            where, sender, state.expected, seq))
        state.resync(seq)
        return
    state.accept_expected()


def scan_deliveries(path, process_id, messages, process_ids, b_prefix, readable, errors):
    handle = open_text(path, errors)
    states = {}
    for sender in process_ids:
        states[sender] = SenderState()
    if handle is None:
        return dict((sender, 0) for sender in process_ids)
    own = OwnBroadcasts()
    id_count = len(process_ids)
    try:
        for index, raw in enumerate(handle, start=1):
            parsed = parse_line(raw)
            kind = parsed[0]
            if kind == "b":
                own.add(parsed[1])
            elif kind == "d":
                check_delivery(
                    "{}:{}".format(path, index), parsed[1], parsed[2], process_id,
                    messages, id_count, b_prefix, readable, states, own, errors)
    except (OSError, UnicodeError) as exc:
        fail(errors, "cannot read {}: {}".format(path, exc))
    finally:
        handle.close()
    return dict((sender, states[sender].prefix) for sender in process_ids)


def join_capped(parts):
    if len(parts) <= LIST_LIMIT:
        return ", ".join(parts)
    hidden = len(parts) - LIST_LIMIT
    return "{}, ... and {} more".format(", ".join(parts[:LIST_LIMIT]), hidden)


def print_report(messages, process_ids, b_prefix, readable, delivered):
    print("config: m={} processes={}".format(messages, len(process_ids)))
    notes = []
    for process_id in process_ids:
        if not readable[process_id]:
            print("process {}: output unreadable".format(process_id))
            continue
        print("process {}: logged b 1..{}".format(process_id, b_prefix[process_id]))
        delivered_bits = [
            "sender {}: {}".format(sender, delivered[process_id][sender]) for sender in process_ids]
        print("  delivered prefix: {}".format(join_capped(delivered_bits)))
        if b_prefix[process_id] < messages:
            print("  note: appears to have stopped early (logged {} of {} broadcasts)".format(
                b_prefix[process_id], messages))
        missing = []
        for sender in process_ids:
            if not readable[sender]:
                continue
            have = delivered[process_id][sender]
            if have < b_prefix[sender]:
                missing.append("sender {} (have {}, broadcast 1..{})".format(
                    sender, have, b_prefix[sender]))
        if missing:
            print("  note: missing deliveries from {} (killed early or not caught up)".format(
                join_capped(missing)))

    readable_ids = [process_id for process_id in process_ids if readable[process_id]]
    for sender in process_ids:
        if not readable_ids or not readable[sender]:
            continue
        longest = 0
        for process_id in readable_ids:
            got = delivered[process_id][sender]
            if got > longest:
                longest = got
        if longest == 0:
            continue
        holders = [
            process_id for process_id in readable_ids if delivered[process_id][sender] == longest]
        holder_text = ", ".join(str(process_id) for process_id in holders)
        for process_id in readable_ids:
            got = delivered[process_id][sender]
            if got >= longest:
                continue
            if got + 1 == longest:
                span = str(longest)
            else:
                span = "{}..{}".format(got + 1, longest)
            notes.append("sender {} seq {} delivered by process {} but not by process {}".format(
                sender, span, holder_text, process_id))
    shown = notes[:LIST_LIMIT]
    for note in shown:
        print("  note: {}".format(note))
    if len(notes) > LIST_LIMIT:
        print("  note: ... and {} more uniform-agreement observations".format(len(notes) - LIST_LIMIT))


def is_complete(messages, process_ids, b_prefix, readable, delivered):
    for process_id in process_ids:
        if not readable[process_id] or b_prefix[process_id] != messages:
            return False
        for sender in process_ids:
            if delivered[process_id][sender] != messages:
                return False
    return True


def print_failures(errors, blank):
    if blank:
        print("")
    for message in errors:
        print("FAIL {}".format(message))
    print("{} problem(s)".format(len(errors)))


def main():
    if len(sys.argv) != 2:
        print("Usage: validate_fifo.py LOG_DIR", file=sys.stderr)
        return 2

    log_dir = sys.argv[1]
    if not os.path.isdir(log_dir):
        print("Not a directory: {}".format(log_dir), file=sys.stderr)
        return 2

    errors = []
    messages = load_config(log_dir, errors)
    process_ids = load_process_ids(log_dir, errors)
    if messages is None or process_ids is None:
        print_failures(errors, False)
        return 1

    process_ids = sorted(process_ids)
    b_prefix = {}
    readable = {}
    for process_id in process_ids:
        path = output_path(log_dir, process_id)
        prefix, ok = scan_broadcasts(path, messages, errors)
        b_prefix[process_id] = prefix
        readable[process_id] = ok

    delivered = {}
    for process_id in process_ids:
        if not readable[process_id]:
            delivered[process_id] = dict((sender, 0) for sender in process_ids)
            continue
        delivered[process_id] = scan_deliveries(
            output_path(log_dir, process_id), process_id, messages, process_ids,
            b_prefix, readable, errors)

    print_report(messages, process_ids, b_prefix, readable, delivered)
    if errors:
        print_failures(errors, True)
        return 1
    if is_complete(messages, process_ids, b_prefix, readable, delivered):
        print("OK: all configured broadcasts and deliveries observed")
    else:
        print("OK: safety checks passed; incomplete run, uniform reliable delivery unverified")
    return 0


if __name__ == "__main__":
    sys.exit(main())
