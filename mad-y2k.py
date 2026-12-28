#!/usr/bin/env python3
"""
MAD — Autonomous Mining Intelligence
Single-file, safety-governed XMRig RandomX supervisor.

Features:
- Explicitly activated XMRig process management
- Adaptive CPU thread governor
- Thermal and system-load protection
- Local XMRig HTTP telemetry (localhost only)
- Hashrate / uptime monitoring when API is available
- JSONL audit archive and state snapshots
- Graceful shutdown and crash recovery
- Dry-run mode by default

Requirements:
  Python 3.9+
  Optional: pip install psutil

Configuration (environment variables):
  MAD_POOL       Mining pool URL, e.g. pool.example:3333
  MAD_WALLET     Your wallet address
  MAD_WORKER     Worker name (default: mad-node-1)
  XMRIG_PATH     Path to your existing XMRig executable (default: xmrig)
  MAD_MAX_THREADS Maximum CPU threads (default: logical CPU count)
  MAD_TEMP_LIMIT Maximum permitted CPU temperature C (default: 80)
  MAD_API_PORT   Local XMRig API port (default: 18088)

Run:
  python mad_autonomous.py                 # safe monitor / dry-run
  python mad_autonomous.py --start         # start mining after config checks
  python mad_autonomous.py --once          # one telemetry report
  python mad_autonomous.py --stop          # request stop via local PID file

This program does not download XMRig, install services, hide processes,
change firewall settings, or persist itself across reboots.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import signal
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

APP_NAME = "MAD Autonomous Mining Intelligence"
BASE_DIR = Path(os.environ.get("MAD_HOME", Path.home() / ".mad-miner"))
LOG_FILE = BASE_DIR / "mad_audit.jsonl"
STATE_FILE = BASE_DIR / "mad_state.json"
PID_FILE = BASE_DIR / "mad_xmrig.pid"

POOL = os.environ.get("MAD_POOL", "").strip()
WALLET = os.environ.get("MAD_WALLET", "").strip()
WORKER = os.environ.get("MAD_WORKER", "mad-node-1").strip()
XMRIG_PATH = os.environ.get("XMRIG_PATH", "xmrig")
API_HOST = "127.0.0.1"
API_PORT = int(os.environ.get("MAD_API_PORT", "18088"))
MAX_THREADS = max(1, int(os.environ.get("MAD_MAX_THREADS", str(os.cpu_count() or 1))))
TEMP_LIMIT = float(os.environ.get("MAD_TEMP_LIMIT", "80"))
MIN_THREADS = 1
LOOP_SECONDS = 15
COOL_DOWN_SECONDS = 45

stop_requested = False
xmrig_process: Optional[subprocess.Popen] = None


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def log(event: str, **data: Any) -> None:
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    record = {"time": now(), "event": event, **data}
    with LOG_FILE.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, sort_keys=True) + "\n")
    print(f"[{record['time']}] {event}: " +
          json.dumps(data, sort_keys=True))


def save_state(state: dict[str, Any]) -> None:
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(STATE_FILE)


def load_state() -> dict[str, Any]:
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def system_metrics() -> dict[str, Any]:
    result: dict[str, Any] = {
        "cpu_percent": None,
        "memory_percent": None,
        "temperature_c": None,
        "logical_cpus": os.cpu_count() or 1,
    }
    try:
        import psutil  # optional dependency
        result["cpu_percent"] = psutil.cpu_percent(interval=0.5)
        result["memory_percent"] = psutil.virtual_memory().percent
        try:
            readings = psutil.sensors_temperatures(fahrenheit=False)
            values = [
                item.current
                for group in readings.values()
                for item in group
                if item.current is not None
            ]
            if values:
                result["temperature_c"] = max(values)
        except (AttributeError, OSError):
            pass
    except ImportError:
        pass

    # Linux fallback: read kernel thermal zones when psutil is unavailable
    if result["temperature_c"] is None and sys.platform.startswith("linux"):
        for path in Path("/sys/class/thermal").glob("thermal_zone*/temp"):
            try:
                raw = float(path.read_text().strip())
                temp = raw / 1000.0 if raw > 1000 else raw
                if -20 <= temp <= 150:
                    if result["temperature_c"] is None:
                        result["temperature_c"] = temp
                    else:
                        result["temperature_c"] = max(result["temperature_c"], temp)
            except (OSError, ValueError):
                continue
    return result


def xmrig_summary() -> Optional[dict[str, Any]]:
    url = f"http://{API_HOST}:{API_PORT}/2/summary"
    try:
        request = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(request, timeout=2) as response:
            data = json.loads(response.read().decode("utf-8"))
            return data if isinstance(data, dict) else None
    except Exception:
        return None


def extract_hashrate(summary: Optional[dict[str, Any]]) -> Optional[float]:
    if not summary:
        return None
    try:
        total = summary.get("hashrate", {}).get("total")
        if isinstance(total, list) and total:
            return float(total[0])
        if isinstance(total, (int, float)):
            return float(total)
    except (TypeError, ValueError, AttributeError):
        pass
    return None


def choose_threads(metrics: dict[str, Any], current: int) -> tuple[int, str]:
    """Conservative governor: only reduce load under pressure; recover gradually."""
    cpu = metrics.get("cpu_percent")
    temp = metrics.get("temperature_c")
    memory = metrics.get("memory_percent")

    if temp is not None and temp >= TEMP_LIMIT:
        return MIN_THREADS, f"thermal limit reached ({temp:.1f} C)"
    if temp is not None and temp >= TEMP_LIMIT - 5:
        return max(MIN_THREADS, min(current, max(1, MAX_THREADS // 2))), \
            f"approaching thermal limit ({temp:.1f} C)"
    if cpu is not None and cpu >= 90:
        return max(MIN_THREADS, current - 1), f"system CPU pressure ({cpu:.0f}%)"
    if memory is not None and memory >= 92:
        return max(MIN_THREADS, current - 1), f"memory pressure ({memory:.0f}%)"
    if cpu is not None and cpu < 55 and (temp is None or temp < TEMP_LIMIT - 12):
        return min(MAX_THREADS, current + 1), "headroom available"
    return current, "stable"


def xmrig_command(threads: int) -> list[str]:
    return [
        XMRIG_PATH,
        "--algo=rx/0",
        f"--url={POOL}",
        f"--user={WALLET}",
        f"--pass={WORKER}",
        f"--threads={threads}",
        "--donate-level=1",
        f"--http-host={API_HOST}",
        f"--http-port={API_PORT}",
        "--http-access-token=mad-local-only",
        "--http-no-restricted",
    ]


def start_xmrig(threads: int) -> subprocess.Popen:
    global xmrig_process
    command = xmrig_command(threads)
    log("xmrig_start_requested", threads=threads, pool=POOL, worker=WORKER)
    try:
        xmrig_process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.STDOUT,
            shell=False,
        )
    except FileNotFoundError:
        log("xmrig_not_found", path=XMRIG_PATH,
            hint="Install XMRig yourself and set XMRIG_PATH.")
        raise
    PID_FILE.write_text(str(xmrig_process.pid), encoding="utf-8")
    log("xmrig_started", pid=xmrig_process.pid, threads=threads)
    return xmrig_process


def stop_xmrig() -> None:
    global xmrig_process
    proc = xmrig_process
    if proc is None and PID_FILE.exists():
        try:
            pid = int(PID_FILE.read_text().strip())
            # Verify the recorded process before signaling it (PID reuse protection).
            try:
                import psutil
                cmdline = psutil.Process(pid).cmdline()
            except ImportError:
                log("xmrig_stop_refused", reason="psutil required to verify detached PID")
                return
            except Exception:
                log("xmrig_stop_no_live_pid")
                PID_FILE.unlink(missing_ok=True)
                return
            if not cmdline or not any("xmrig" in str(part).lower() for part in cmdline):
                log("xmrig_stop_refused", reason="PID does not appear to be XMRig", pid=pid)
                PID_FILE.unlink(missing_ok=True)
                return
            if platform.system() == "Windows":
                subprocess.run(["taskkill", "/PID", str(pid), "/T"], check=False,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            else:
                os.kill(pid, signal.SIGTERM)
            log("xmrig_stop_signal_sent", pid=pid)
        except (ValueError, OSError, ProcessLookupError):
            log("xmrig_stop_no_live_pid")
        PID_FILE.unlink(missing_ok=True)
        return

    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        log("xmrig_stopped", pid=proc.pid)
    PID_FILE.unlink(missing_ok=True)
    xmrig_process = None


def validate_config() -> None:
    if not POOL or not WALLET:
        raise ValueError(
            "Set MAD_POOL and MAD_WALLET before using --start. "
            "Example: MAD_POOL=pool.example:3333 MAD_WALLET=YOUR_WALLET"
        )
    if API_PORT < 1024 or API_PORT > 65535:
        raise ValueError("MAD_API_PORT must be between 1024 and 65535.")
    if TEMP_LIMIT < 50 or TEMP_LIMIT > 100:
        raise ValueError("MAD_TEMP_LIMIT must be between 50 and 100 C.")


def print_report() -> dict[str, Any]:
    metrics = system_metrics()
    summary = xmrig_summary()
    report = {
        "app": APP_NAME,
        "mode": "telemetry",
        "metrics": metrics,
        "xmrig_api_online": summary is not None,
        "hashrate_hs": extract_hashrate(summary),
        "xmrig_connection": summary.get("connection") if summary else None,
    }
    print(json.dumps(report, indent=2))
    return report


def handle_signal(signum: int, _frame: Any) -> None:
    global stop_requested
    stop_requested = True
    print(f"\nReceived signal {signum}; shutting down safely...")


def run_supervisor() -> int:
    global stop_requested
    validate_config()
    BASE_DIR.mkdir(parents=True, exist_ok=True)

    threads = max(MIN_THREADS, min(MAX_THREADS, MAX_THREADS))
    state = load_state()
    previous_threads = int(state.get("threads", threads))
    if 1 <= previous_threads <= MAX_THREADS:
        threads = previous_threads

    signal.signal(signal.SIGINT, handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, handle_signal)

    print(f"{APP_NAME} — RandomX supervisor")
    print(f"Pool: {POOL} | Worker: {WORKER}")
    print(f"Thread ceiling: {MAX_THREADS} | Thermal ceiling: {TEMP_LIMIT:.1f} C")
    print("Press Ctrl+C to stop.\n")

    start_xmrig(threads)
    last_restart = 0.0
    while not stop_requested:
        if xmrig_process is not None and xmrig_process.poll() is not None:
            code = xmrig_process.returncode
            log("xmrig_exited", return_code=code)
            time.sleep(5)
            if stop_requested:
                break
            log("xmrig_recovery_attempt")
            start_xmrig(threads)

        metrics = system_metrics()
        recommended, reason = choose_threads(metrics, threads)
        summary = xmrig_summary()
        hashrate = extract_hashrate(summary)

        log(
            "telemetry",
            cpu_percent=metrics.get("cpu_percent"),
            memory_percent=metrics.get("memory_percent"),
            temperature_c=metrics.get("temperature_c"),
            threads=threads,
            hashrate_hs=hashrate,
            governor_reason=reason,
        )

        # Restart only when the recommended thread count changes, and rate-limit
        # restarts to avoid churn. A thermal emergency is handled immediately.
        hot = metrics.get("temperature_c") is not None and \
              metrics["temperature_c"] >= TEMP_LIMIT
        if recommended != threads and (hot or time.time() - last_restart > 120):
            log("adaptive_reconfiguration", old_threads=threads,
                new_threads=recommended, reason=reason)
            stop_xmrig()
            threads = recommended
            if not stop_requested:
                start_xmrig(threads)
            last_restart = time.time()

        save_state({
            "updated_at": now(),
            "threads": threads,
            "last_hashrate_hs": hashrate,
            "last_metrics": metrics,
            "pool": POOL,
            "worker": WORKER,
        })
        for _ in range(LOOP_SECONDS):
            if stop_requested:
                break
            time.sleep(1)

    stop_xmrig()
    log("supervisor_shutdown_complete")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=APP_NAME)
    parser.add_argument("--start", action="store_true",
                        help="explicitly start the XMRig supervisor")
    parser.add_argument("--once", action="store_true",
                        help="print one telemetry report and exit")
    parser.add_argument("--stop", action="store_true",
                        help="stop the process recorded in MAD's PID file")
    args = parser.parse_args()

    if args.stop:
        stop_xmrig()
        return 0
    if args.once:
        print_report()
        return 0
    if args.start:
        try:
            return run_supervisor()
        except (ValueError, OSError) as exc:
            print(f"Configuration/start error: {exc}", file=sys.stderr)
            return 2

    print(f"{APP_NAME}")
    print("SAFE MODE: mining is not active.")
    print("Telemetry:")
    print_report()
    print("\nTo activate, configure MAD_POOL and MAD_WALLET, then run:")
    print("  python mad_autonomous.py --start")
    print("Optional dependency for richer metrics: pip install psutil")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
