#!/usr/bin/env python3
"""Sweep FIFO uniform reliable broadcast and append one CSV row per run.

The default list is 15 points, not a full product of the axes. Pass
--processes to build a product instead.

Each process broadcasts m messages. The run lasts --duration seconds, then
SIGTERM, then up to --log-wait seconds for the shutdown hook to flush logs.
deliveries/s is the sum of d lines across every process, divided by duration.
"""

import argparse
import csv
import itertools
import os
import shlex
import signal
import subprocess
import sys
import threading
import time
from typing import Dict, List, NamedTuple, Optional, Sequence, Set

READ_SIZE = 8 * 1024 * 1024
OUTPUT_LIMIT = 64 * 1024 * 1024
DEFAULT_M = 100_000_000
SAMPLE_S = 1.0

COLUMNS = [
    "run_id",
    "started_at",
    "n",
    "m",
    "link_window",
    "timeout_ms",
    "urb_window",
    "java_opts",
    "duration_s",
    "log_wait_s",
    "delivered",
    "rate_per_s",
    "sent_total",
    "finished",
    "check",
    "check_errors",
    "check_first_error",
    "check_s",
    "early_deaths",
    "killed",
    "port_wait_s",
    "mem_total_kib",
    "mem_available_min_kib",
    "rss_sum_max_kib",
    "rss_max_kib",
    "hwm_max_kib",
    "output_max_bytes",
    "output_sum_bytes",
    "output_over_64mib",
    "error",
    "wall_s",
    "run_dir",
]

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPT_DIR)
DEFAULT_RUNSCRIPT = os.path.join(REPO_ROOT, "template_java", "run.sh")
_ACTIVE = []


class Point(NamedTuple):
    n: int
    m: int
    link_window: int
    timeout_ms: int
    urb_window: int
    java_opts: str


class Settings(NamedTuple):
    runscript: str
    out_dir: str
    port_base: int
    duration: float
    log_wait: float
    port_timeout: float
    keep_outputs: bool


def default_timeout_ms(n: int) -> int:
    # Main.java uses this when TIMEOUT_MS is unset. The 16 does not follow WINDOW.
    senders = n - 1
    return max(4, int(round(1.2 * senders * 16 * 0.136)))


def first_points() -> List[Point]:
    points = []
    for n in (5, 20, 50):
        points.append(Point(n, DEFAULT_M, 16, default_timeout_ms(n), 1024, ""))
    for n in (5, 20):
        timeout_ms = default_timeout_ms(n)
        points.append(Point(n, DEFAULT_M, 64, timeout_ms, 1024, ""))
        points.append(Point(n, DEFAULT_M, 16, max(4, timeout_ms // 2), 1024, ""))
        points.append(Point(n, DEFAULT_M, 16, timeout_ms, 4096, ""))
        points.append(Point(n, DEFAULT_M, 16, timeout_ms, 1024, "-Xmx64m -XX:+UseSerialGC"))
    points.append(Point(5, DEFAULT_M, 16, default_timeout_ms(5), 1024, "-Xmx32m -XX:+UseSerialGC"))
    points.append(Point(5, DEFAULT_M, 16, default_timeout_ms(5), 1024, "-Xmx256m -XX:+UseG1GC"))
    points.append(Point(128, DEFAULT_M, 16, default_timeout_ms(128), 1024, "-Xmx32m -XX:+UseSerialGC"))
    points.append(Point(128, DEFAULT_M, 16, default_timeout_ms(128), 1024, ""))
    return points


def product_points(processes, messages, windows, timeouts, urb_windows, java_opts) -> List[Point]:
    points = []
    opts = java_opts if java_opts else [""]
    timeout_list = timeouts
    for n, m, window, urb, opt in itertools.product(processes, messages, windows, urb_windows, opts):
        chosen = timeout_list if timeout_list is not None else [default_timeout_ms(n)]
        for timeout_ms in chosen:
            points.append(Point(n, m, window, timeout_ms, urb, opt))
    return points


def fmt_float(value) -> str:
    number = float(value)
    if number.is_integer() and abs(number) < 1e16:
        return str(int(number))
    return format(number, ".10f").rstrip("0").rstrip(".")


def resume_key(row: dict) -> tuple:
    return (
        str(int(row["n"])),
        str(int(row["m"])),
        str(int(row["link_window"])),
        str(int(row["timeout_ms"])),
        str(int(row["urb_window"])),
        "" if row.get("java_opts") is None else str(row["java_opts"]),
        fmt_float(row["duration_s"]),
        fmt_float(row["log_wait_s"]),
    )


def point_key(point: Point, duration: float, log_wait: float) -> tuple:
    return (
        str(point.n),
        str(point.m),
        str(point.link_window),
        str(point.timeout_ms),
        str(point.urb_window),
        point.java_opts,
        fmt_float(duration),
        fmt_float(log_wait),
    )


def _forbidden_cwd_name(path: str) -> Optional[str]:
    cwd = os.path.realpath(os.getcwd())
    real = os.path.realpath(path)
    rel = os.path.relpath(real, cwd)
    if rel == os.curdir or rel.split(os.sep)[0] == os.pardir:
        return None
    for part in rel.split(os.sep):
        if part in ("deploy", "logs"):
            return part
    return None


def safe_out_dir(raw: str, repo_root: str) -> str:
    path = os.path.realpath(os.path.expanduser(raw))
    template = os.path.realpath(os.path.join(repo_root, "template_java"))
    if path == template or path.startswith(template + os.sep):
        raise SystemExit("refusing --out inside template_java: {}".format(path))
    forbidden = _forbidden_cwd_name(path)
    if forbidden:
        raise SystemExit("refusing to create '{}' inside the working directory".format(forbidden))
    return path


def reject_cwd_name(path: str) -> None:
    forbidden = _forbidden_cwd_name(path)
    if forbidden:
        raise SystemExit("refusing to create '{}' inside the working directory".format(forbidden))


def load_csv(path: str):
    rows = []
    keys = set()
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        return rows, keys
    with open(path, "r", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            return rows, keys
        if list(reader.fieldnames) != COLUMNS:
            raise SystemExit("CSV header in {} does not match this script".format(path))
        for row in reader:
            rows.append(row)
            keys.add(resume_key(row))
    return rows, keys


def open_csv_writer(path: str):
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    exists = os.path.exists(path) and os.path.getsize(path) > 0
    handle = open(path, "a", newline="", encoding="utf-8")
    writer = csv.DictWriter(handle, fieldnames=COLUMNS, lineterminator="\n")
    if not exists:
        writer.writeheader()
        handle.flush()
    return handle, writer


def parse_proc_net_udp(text: str, wanted: Set[int]) -> Set[int]:
    found = set()
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 2 or ":" not in parts[1]:
            continue
        try:
            port = int(parts[1].rsplit(":", 1)[1], 16)
        except ValueError:
            continue
        if port in wanted:
            found.add(port)
    return found


def bound_ports(wanted: Set[int]) -> Set[int]:
    found = set()
    for path in ("/proc/net/udp", "/proc/net/udp6"):
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as handle:
                found.update(parse_proc_net_udp(handle.read(), wanted))
        except OSError:
            continue
    return found


def port_set(port_base: int, n: int) -> Set[int]:
    return set(range(port_base + 1, port_base + n + 1))


def join_errors(left: str, right: str) -> str:
    if left and right:
        return left + "; " + right
    return left or right or ""


def count_prefixed(path: str, prefix: bytes) -> int:
    keep = len(prefix) - 1
    total = 0
    prev = b"\n"
    with open(path, "rb", buffering=0) as handle:
        while True:
            chunk = handle.read(READ_SIZE)
            if not chunk:
                break
            data = prev + chunk
            total += data.count(prefix)
            prev = data[-keep:]
    return total


def output_path(run_dir: str, logical: int) -> str:
    return os.path.join(run_dir, "proc{:02d}.output".format(logical))


def score_counts(run_dir: str, n: int, messages: int):
    delivered = 0
    sent_total = 0
    finished_n = 0
    missing = []
    for logical in range(1, n + 1):
        path = output_path(run_dir, logical)
        if not os.path.isfile(path):
            missing.append(logical)
            continue
        b_count = count_prefixed(path, b"\nb ")
        d_count = count_prefixed(path, b"\nd ")
        sent_total += b_count
        delivered += d_count
        if b_count >= messages:
            finished_n += 1
    error = ""
    if missing:
        shown = ",".join(str(item) for item in missing[:8])
        error = "missing output: {}".format(shown)
    finished = 1 if finished_n == n and not missing else 0
    return delivered, sent_total, finished, error


def output_sizes(run_dir: str, n: int):
    largest = 0
    total = 0
    for logical in range(1, n + 1):
        path = output_path(run_dir, logical)
        if not os.path.isfile(path):
            continue
        size = os.path.getsize(path)
        total += size
        if size > largest:
            largest = size
    over = 1 if largest > OUTPUT_LIMIT else 0
    return largest, total, over


def run_validator(run_dir: str, output_sum: int):
    started = time.perf_counter()
    if output_sum > OUTPUT_LIMIT:
        return "skipped-large", 0, "", time.perf_counter() - started
    validator = os.path.join(SCRIPT_DIR, "validate_fifo.py")
    try:
        result = subprocess.run(
            [sys.executable, validator, run_dir],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=90,
            text=True,
        )
    except subprocess.TimeoutExpired as exc:
        text = exc.stdout or ""
        if isinstance(text, bytes):
            text = text.decode("utf-8", "replace")
        first = next((line for line in text.splitlines() if line.startswith("FAIL ")), "")
        return "timeout", 1, first, time.perf_counter() - started
    lines = result.stdout.splitlines()
    fails = [line for line in lines if line.startswith("FAIL ")]
    status = "ok" if result.returncode == 0 else "fail"
    return status, len(fails), fails[0] if fails else "", time.perf_counter() - started


def read_meminfo():
    total = None
    avail = None
    with open("/proc/meminfo", "r", encoding="utf-8") as handle:
        for line in handle:
            if line.startswith("MemTotal:"):
                total = int(line.split()[1])
            elif line.startswith("MemAvailable:"):
                avail = int(line.split()[1])
    if total is None or avail is None:
        raise OSError("MemTotal or MemAvailable missing")
    return total, avail


def read_status(pid: int):
    rss = None
    hwm = None
    with open("/proc/{}/status".format(pid), "r", encoding="utf-8") as handle:
        for line in handle:
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1])
            elif line.startswith("VmHWM:"):
                hwm = int(line.split()[1])
    return rss, hwm


class MemorySampler:
    def __init__(self, pids: Sequence[int]):
        self.pids = list(pids)
        self.stop = threading.Event()
        self.total = ""
        self.avail_min = None
        self.rss_sum_max = 0
        self.rss_max = 0
        self.hwm_max = 0
        self.error = ""
        self.thread = threading.Thread(target=self._loop, name="mem-sample", daemon=True)

    def start(self):
        self.thread.start()

    def finish(self):
        self.stop.set()
        self.thread.join(timeout=5)

    def _loop(self):
        while not self.stop.is_set():
            try:
                total, avail = read_meminfo()
            except OSError as exc:
                if not self.error:
                    self.error = "meminfo: {}".format(exc)
            else:
                self.total = str(total)
                if self.avail_min is None or avail < self.avail_min:
                    self.avail_min = avail
                rss_sum = 0
                for pid in self.pids:
                    try:
                        rss, hwm = read_status(pid)
                    except OSError:
                        continue
                    if rss is not None:
                        rss_sum += rss
                        if rss > self.rss_max:
                            self.rss_max = rss
                    if hwm is not None and hwm > self.hwm_max:
                        self.hwm_max = hwm
                if rss_sum > self.rss_sum_max:
                    self.rss_sum_max = rss_sum
            self.stop.wait(SAMPLE_S)


def group_alive(proc: subprocess.Popen) -> bool:
    proc.poll()
    try:
        os.killpg(proc.pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def signal_group(pid: int, sig: int) -> bool:
    try:
        os.killpg(pid, sig)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _on_signal(signum, _frame):
    for proc in list(_ACTIVE):
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            pass
    if signum == signal.SIGINT:
        raise KeyboardInterrupt
    raise SystemExit(128 + signum)


def wait_ready(run_dir: str, procs, timeout: float) -> List[int]:
    # The 120 s clock starts once each process has entered the broadcast loop.
    # Popen returns at fork, which would credit startup as delivery time.
    pending = {logical: proc for logical, proc in procs}
    deadline = time.perf_counter() + timeout
    while pending and time.perf_counter() < deadline:
        ready = []
        for logical, proc in pending.items():
            if not group_alive(proc):
                ready.append(logical)
                continue
            path = os.path.join(run_dir, "proc{:02d}.stdout".format(logical))
            try:
                with open(path, "rb") as handle:
                    if b"Broadcasting and delivering" in handle.read():
                        ready.append(logical)
            except OSError:
                pass
        for logical in ready:
            del pending[logical]
        if pending:
            time.sleep(0.2)
    return sorted(pending)


def _wait(procs, seconds: float, deaths: Optional[List[str]], stop_when_empty: bool) -> None:
    deadline = time.perf_counter() + seconds
    seen = set()
    while True:
        for logical, proc in procs:
            if logical in seen:
                continue
            if not group_alive(proc):
                seen.add(logical)
                if deaths is not None:
                    code = proc.returncode
                    deaths.append("{}:{}".format(logical, "?" if code is None else code))
        now = time.perf_counter()
        if now >= deadline:
            return
        if stop_when_empty and len(seen) == len(procs):
            return
        time.sleep(min(1.0, deadline - now))


def _signal_live(procs, sig: int) -> int:
    count = 0
    for _logical, proc in procs:
        if group_alive(proc) and signal_group(proc.pid, sig):
            count += 1
    return count


def _reap(procs) -> None:
    for _logical, proc in procs:
        if group_alive(proc):
            signal_group(proc.pid, signal.SIGKILL)
        proc.poll()
        try:
            _ACTIVE.remove(proc)
        except ValueError:
            pass


def wait_until_free(ports: Set[int], timeout: float):
    started = time.perf_counter()
    deadline = started + timeout
    while True:
        busy = bound_ports(ports)
        if not busy:
            return time.perf_counter() - started, ""
        if time.perf_counter() >= deadline:
            waited = time.perf_counter() - started
            listed = ",".join(str(port) for port in sorted(busy))
            return waited, "ports still bound after {:.1f}s: {}".format(waited, listed)
        time.sleep(0.25)


def write_run_files(run_dir: str, point: Point, port_base: int):
    hosts_path = os.path.join(run_dir, "hosts")
    config_path = os.path.join(run_dir, "config")
    with open(hosts_path, "w", encoding="utf-8") as handle:
        for process_id in range(1, point.n + 1):
            handle.write("{} 127.0.0.1 {}\n".format(process_id, port_base + process_id))
    with open(config_path, "w", encoding="utf-8") as handle:
        handle.write("{}\n".format(point.m))
    return hosts_path, config_path


def allocate_run_dir(runs_root: str, point: Point):
    now = time.time()
    stamp = time.strftime("%m%d-%H%M%S", time.localtime(now))
    millis = int(now * 1000) % 1000
    base = "n{}-w{}-t{}-u{}-{}-{:03d}".format(
        point.n, point.link_window, point.timeout_ms, point.urb_window, stamp, millis
    )
    for suffix in ("", "-2", "-3", "-4", "-5"):
        run_id = base + suffix
        path = os.path.join(runs_root, run_id)
        try:
            os.makedirs(path)
        except FileExistsError:
            continue
        return run_id, path
    raise RuntimeError("could not allocate a run directory under {}".format(runs_root))


def java_argv(runscript: str, java_opts: str, logical: int, hosts: str, config: str, run_dir: str):
    jar = os.path.join(os.path.dirname(os.path.abspath(runscript)), "bin", "da_proc.jar")
    argv = ["java"]
    if java_opts:
        argv.extend(shlex.split(java_opts))
    argv.extend(
        [
            "-jar",
            jar,
            "--id",
            str(logical),
            "--hosts",
            hosts,
            "--output",
            output_path(run_dir, logical),
            config,
        ]
    )
    return argv


def start_process(runscript, logical, hosts, config, run_dir, env, java_opts):
    stdout_f = open(os.path.join(run_dir, "proc{:02d}.stdout".format(logical)), "wb")
    try:
        stderr_f = open(os.path.join(run_dir, "proc{:02d}.stderr".format(logical)), "wb")
        try:
            proc = subprocess.Popen(
                java_argv(runscript, java_opts, logical, hosts, config, run_dir),
                stdout=stdout_f,
                stderr=stderr_f,
                env=env,
                start_new_session=True,
            )
        finally:
            stderr_f.close()
    finally:
        stdout_f.close()
    return proc


def run_env(point: Point):
    env = os.environ.copy()
    env["WINDOW"] = str(point.link_window)
    env["TIMEOUT_MS"] = str(point.timeout_ms)
    env["URB_WINDOW"] = str(point.urb_window)
    env.pop("JAVA_TOOL_OPTIONS", None)
    return env


def empty_row(point: Point, settings: Settings, run_id: str, run_dir: str, started_at: str) -> dict:
    row = {name: "" for name in COLUMNS}
    row.update(
        {
            "run_id": run_id,
            "started_at": started_at,
            "n": point.n,
            "m": point.m,
            "link_window": point.link_window,
            "timeout_ms": point.timeout_ms,
            "urb_window": point.urb_window,
            "java_opts": point.java_opts,
            "duration_s": fmt_float(settings.duration),
            "log_wait_s": fmt_float(settings.log_wait),
            "run_dir": run_dir,
        }
    )
    return row


def execute_run(point: Point, settings: Settings) -> dict:
    started = time.perf_counter()
    started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    run_id, run_dir = allocate_run_dir(os.path.join(settings.out_dir, "runs"), point)
    row = empty_row(point, settings, run_id, run_dir, started_at)
    procs = []
    sampler = None
    try:
        hosts, config = write_run_files(run_dir, point, settings.port_base)
        ports = port_set(settings.port_base, point.n)
        busy = bound_ports(ports)
        if busy:
            row["error"] = "ports busy: {}".format(",".join(str(port) for port in sorted(busy)))
            return row
        env = run_env(point)
        try:
            for logical in range(1, point.n + 1):
                proc = start_process(
                    settings.runscript, logical, hosts, config, run_dir, env, point.java_opts
                )
                procs.append((logical, proc))
                _ACTIVE.append(proc)
        except Exception as exc:
            row["error"] = "start failed: {}".format(exc)
            _reap(procs)
            return row
        sampler = MemorySampler([proc.pid for _logical, proc in procs])
        sampler.start()
        not_ready = wait_ready(run_dir, procs, 90)
        if not_ready:
            shown = ",".join(str(item) for item in not_ready[:8])
            row["error"] = join_errors(row["error"], "not ready: {}".format(shown))
        deaths = []
        _wait(procs, settings.duration, deaths, False)
        row["early_deaths"] = ";".join(deaths)
        _signal_live(procs, signal.SIGTERM)
        _wait(procs, settings.log_wait, None, True)
        row["killed"] = _signal_live(procs, signal.SIGKILL)
        for _logical, proc in procs:
            proc.poll()
        waited, port_err = wait_until_free(ports, settings.port_timeout)
        row["port_wait_s"] = "{:.3f}".format(waited)
        if port_err:
            row["error"] = join_errors(row["error"], port_err)
        if sampler is not None:
            sampler.finish()
            row["mem_total_kib"] = sampler.total
            row["mem_available_min_kib"] = "" if sampler.avail_min is None else sampler.avail_min
            row["rss_sum_max_kib"] = sampler.rss_sum_max
            row["rss_max_kib"] = sampler.rss_max
            row["hwm_max_kib"] = sampler.hwm_max
            if sampler.error:
                row["error"] = join_errors(row["error"], sampler.error)
            sampler = None
        try:
            delivered, sent_total, finished, score_error = score_counts(run_dir, point.n, point.m)
            largest, total, over = output_sizes(run_dir, point.n)
            check, check_errors, check_first, check_s = run_validator(run_dir, total)
        except Exception as exc:
            row["error"] = join_errors(row["error"], "score: {}".format(exc))
        else:
            row["delivered"] = delivered
            row["rate_per_s"] = "{:.2f}".format(delivered / settings.duration)
            row["sent_total"] = sent_total
            row["finished"] = finished
            row["check"] = check
            row["check_errors"] = check_errors
            row["check_first_error"] = check_first
            row["check_s"] = "{:.4f}".format(check_s)
            row["output_max_bytes"] = largest
            row["output_sum_bytes"] = total
            row["output_over_64mib"] = over
            if score_error:
                row["error"] = join_errors(row["error"], score_error)
        if not settings.keep_outputs:
            for logical in range(1, point.n + 1):
                try:
                    os.remove(output_path(run_dir, logical))
                except OSError:
                    pass
        return row
    finally:
        if sampler is not None:
            sampler.finish()
        _reap(procs)
        row["wall_s"] = "{:.3f}".format(time.perf_counter() - started)


def _int_list(lo: int, hi: int):
    def parse(text: str):
        values = []
        for part in text.split(","):
            value = int(part)
            if value < lo or value > hi:
                raise argparse.ArgumentTypeError("{} is outside {}..{}".format(value, lo, hi))
            values.append(value)
        if not values:
            raise argparse.ArgumentTypeError("empty list")
        return values

    return parse


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Sweep FIFO URB. With no axis flags, run the 15-point first list.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "first list\n"
            "  python3 tools/perf_sweep.py --build\n"
            "dry run\n"
            "  python3 tools/perf_sweep.py --dry-run\n"
        ),
    )
    parser.add_argument("--runscript", default=DEFAULT_RUNSCRIPT)
    parser.add_argument("--out", default=os.path.expanduser("~/fifo-perf-sweep-out"))
    parser.add_argument("--csv", default=None)
    parser.add_argument("--processes", type=_int_list(1, 128), default=None)
    parser.add_argument("--messages", type=_int_list(1, 2147483647), default=[DEFAULT_M])
    parser.add_argument("--windows", type=_int_list(1, 2147483647), default=[16])
    parser.add_argument("--timeouts", type=_int_list(1, 2147483647), default=None)
    parser.add_argument("--urb-windows", type=_int_list(1, 2147483647), default=[1024])
    parser.add_argument("--java-opts", action="append", default=None)
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--log-wait", type=float, default=60.0)
    parser.add_argument("--port-base", type=int, default=11000)
    parser.add_argument("--port-timeout", type=float, default=60.0)
    parser.add_argument("--build", action="store_true")
    parser.add_argument("--keep-outputs", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.duration <= 0 or args.log_wait < 0 or args.port_timeout < 0:
        raise SystemExit("duration must be positive and waits must be >= 0")
    return args


def selected_points(args) -> List[Point]:
    explicit = any(
        value is not None
        for value in (args.processes, args.timeouts, args.java_opts)
    )
    # --windows and --urb-windows have defaults, so they alone do not leave the first list.
    if args.processes is None and args.timeouts is None and args.java_opts is None:
        if args.windows != [16] or args.urb_windows != [1024] or args.messages != [DEFAULT_M]:
            explicit = True
    if not explicit and args.processes is None:
        return first_points()
    processes = args.processes if args.processes is not None else [5, 20, 50, 128]
    return product_points(
        processes,
        args.messages,
        args.windows,
        args.timeouts,
        args.urb_windows,
        args.java_opts,
    )


def run_build(runscript: str) -> None:
    build = os.path.join(os.path.dirname(os.path.abspath(runscript)), "build.sh")
    if not os.path.isfile(build):
        raise SystemExit("build script not found: {}".format(build))
    print("building {}".format(build), flush=True)
    result = subprocess.run(["bash", build])
    if result.returncode != 0:
        raise SystemExit(result.returncode)


def print_dry_run(points: Sequence[Point], done: Set[tuple], duration: float, log_wait: float) -> None:
    pending = 0
    for index, point in enumerate(points, start=1):
        key = point_key(point, duration, log_wait)
        state = "done" if key in done else "run"
        if state == "run":
            pending += 1
        print(
            "{:02d} {} n={} window={} timeout_ms={} urb={} java={} m={}".format(
                index,
                state,
                point.n,
                point.link_window,
                point.timeout_ms,
                point.urb_window,
                point.java_opts or "-",
                point.m,
            ),
            flush=True,
        )
    each = duration + log_wait
    print(
        "{} pending, about {:.0f} min of run+log-wait before startup and checks".format(
            pending, pending * each / 60.0
        ),
        flush=True,
    )


def main(argv=None) -> int:
    args = parse_args(argv)
    runscript = os.path.abspath(args.runscript)
    if not os.path.isfile(runscript):
        raise SystemExit("run script not found: {}".format(runscript))
    out_dir = safe_out_dir(args.out, REPO_ROOT)
    csv_path = (
        os.path.realpath(os.path.expanduser(args.csv))
        if args.csv
        else os.path.join(out_dir, "results.csv")
    )
    reject_cwd_name(csv_path)
    points = selected_points(args)
    if not points:
        raise SystemExit("no points")
    max_n = max(point.n for point in points)
    if args.port_base + max_n > 65535 or args.port_base < 0:
        raise SystemExit("ports fall outside 1..65535")
    if os.path.exists(csv_path):
        rows, done = load_csv(csv_path)
    else:
        rows, done = [], set()
    if args.dry_run:
        print_dry_run(points, done, args.duration, args.log_wait)
        return 0
    if args.build:
        run_build(runscript)
    jar = os.path.join(os.path.dirname(runscript), "bin", "da_proc.jar")
    if not os.path.isfile(jar):
        raise SystemExit("missing {} (build first or pass --build)".format(jar))
    os.makedirs(out_dir, exist_ok=True)
    settings = Settings(
        runscript,
        out_dir,
        args.port_base,
        args.duration,
        args.log_wait,
        args.port_timeout,
        args.keep_outputs,
    )
    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)
    handle = None
    try:
        handle, writer = open_csv_writer(csv_path)
        for point in points:
            key = point_key(point, args.duration, args.log_wait)
            if key in done:
                continue
            row = execute_run(point, settings)
            writer.writerow(row)
            handle.flush()
            os.fsync(handle.fileno())
            done.add(key)
            rows.append(row)
            print(
                "n={n} window={link_window} timeout_ms={timeout_ms} urb={urb_window} java={java_opts} "
                "delivered={delivered} rate={rate_per_s} mem_available_min_kib={mem_available_min_kib} "
                "rss_sum_max_kib={rss_sum_max_kib} output_max_bytes={output_max_bytes} "
                "check={check} error={error}".format(**row),
                flush=True,
            )
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return 130
    finally:
        for proc in list(_ACTIVE):
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except OSError:
                pass
        _ACTIVE.clear()
        if handle is not None:
            handle.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
