"""Run the three CCMS 84-rack performance profiles.

Profiles
--------
``simulator-extreme``
    84 racks / 168 tasks using the repository's production
    ``core/simulation/MPD.py`` simulator. W2002 requests are sent without a cool-down. This is the
    full-scale ramp-up / tail-latency case and is intended to expose the
    worst-case behaviour as the active task count grows.

``simulator-stable``
    84 racks / 168 tasks using the same MPD.py process. The next W2002
    waits for a stable CPU sample window, followed by the configured
    inter-rack delay and a measured steady workload after all tasks are ready.

``real-mpd-rack21``
    Rack 21 only.  The test starts the real CCMS and sends W2002 through the
    CCS XML socket, calls RemoteBatteryModeAPI to connect the devices and enter
    battery mode, but it does not start MPD.py or any MPD simulator.
    The two physical MPDs must connect to the FlowControl ports 20041 and
    20042 and answer the protocol themselves. Battery mode is exited in cleanup.

The script never fabricates measurements.  The 19.88 s and 7.81 s values are
kept as reference values in the report only; the measured values are always
calculated from the current run.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import re
import statistics
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Iterable

import psutil


REPO_ROOT = Path(__file__).resolve().parents[2]
CORE_ROOT = REPO_ROOT / "core"
SIMULATION_ROOT = CORE_ROOT / "simulation"
for import_path in (str(CORE_ROOT), str(SIMULATION_ROOT)):
    if import_path not in sys.path:
        sys.path.insert(0, import_path)

from ccms_e2e_performance_test import (  # noqa: E402
    CCSChannel,
    HostResourceMonitor,
    MappingModel,
    iso_time,
    utc_now,
)
from remote_mode_api import RemoteBatteryModeAPI  # noqa: E402


CASE_CHOICES = (
    "simulator-extreme",
    "simulator-stable",
    "real-mpd-rack21",
)
REFERENCE_EXTREME_MS = 19_880.0
REFERENCE_STABLE_MS = 7_810.0
PROFILE_TEST_INFO = {
    "simulator-extreme": {
        "test_id": "PT-84-RAMP-001",
        "test_name": "84-Racks W2002 逐步啟動測試",
        "purpose": "依序送出 84 個 W2002，記錄每個 Rack 的回覆延遲。",
    },
    "simulator-stable": {
        "test_id": "PT-84-STABLE-001",
        "test_name": "84-Racks W2002 穩定啟動測試",
        "purpose": "每個 W2002 回覆後等待 CPU 穩定，再啟動下一個 Rack。",
    },
    "real-mpd-rack21": {
        "test_id": "PT-R21-MPD-001",
        "test_name": "第 21 機架實體 MPD 連線測試",
        "purpose": "呼叫 RemoteBatteryModeAPI 後，確認 C00041/C00042 實體 MPD TCP 連線。",
    },
}


def percentile(values: Iterable[float], quantile: float) -> float | None:
    """Return a linearly interpolated percentile without external packages."""

    ordered = sorted(float(value) for value in values)
    if not ordered:
        return None
    if len(ordered) == 1:
        return round(ordered[0], 6)
    position = (len(ordered) - 1) * quantile
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    value = ordered[lower] + (ordered[upper] - ordered[lower]) * fraction
    return round(value, 6)


def latency_summary(samples: list[dict[str, Any]]) -> dict[str, Any]:
    latencies = [
        float(sample["latency_ms"])
        for sample in samples
        if sample.get("latency_ms") is not None
    ]
    successes = sum(1 for sample in samples if sample.get("success"))
    errors = len(samples) - successes
    return {
        "count": len(samples),
        "success": successes,
        "errors": errors,
        "min_ms": round(min(latencies), 6) if latencies else None,
        "mean_ms": round(statistics.mean(latencies), 6) if latencies else None,
        "p50_ms": percentile(latencies, 0.50),
        "p95_ms": percentile(latencies, 0.95),
        "p99_ms": percentile(latencies, 0.99),
        "max_ms": round(max(latencies), 6) if latencies else None,
    }


def expected_reply(operation: str) -> str:
    return {
        "W2002": "StoreHouseStatusReply",
        "W2003": "StoreHouseStepCheckReply",
        "W2004": "StoreHouseNGCheckReply",
        "W2005": "JudgmentCompletionNotificationReply",
    }[operation]


class CCMSChild:
    """Start and stop only the CCMS process created by this test run."""

    def __init__(self, args: argparse.Namespace, log_path: Path):
        self.args = args
        self.log_path = log_path
        self.process: subprocess.Popen[Any] | None = None
        self.log_handle = None

    def start(self) -> None:
        if not self.args.start_ccms:
            return

        env = os.environ.copy()
        env["CCMS_MEAS_WRITE_INTERVAL"] = str(self.args.meas_write_interval)
        env["CCMS_CCS_IP"] = self.args.ccs_host
        env["CCMS_CCS_PORT"] = str(self.args.ccs_port)
        env["CCMS_IP"] = self.args.mpd_host
        if self.args.influx_url:
            env["CCMS_INFLUXDB_URL"] = self.args.influx_url
        if self.args.influx_org:
            env["CCMS_INFLUXDB_ORG"] = self.args.influx_org
        if self.args.influx_bucket:
            env["CCMS_INFLUXDB_BUCKET"] = self.args.influx_bucket
        if self.args.influx_token_file:
            env["CCMS_INFLUXDB_TOKEN"] = Path(
                self.args.influx_token_file
            ).read_text(encoding="utf-8-sig").strip()

        self.log_handle = self.log_path.open("w", encoding="utf-8")
        self.process = subprocess.Popen(
            [sys.executable, str(Path(self.args.ccms_script).resolve())],
            cwd=str(REPO_ROOT),
            env=env,
            stdout=self.log_handle,
            stderr=subprocess.STDOUT,
        )

    def stop(self) -> None:
        if self.process is None:
            return

        try:
            import psutil

            root = psutil.Process(self.process.pid)
            children = root.children(recursive=True)
            for process in reversed(children):
                try:
                    process.terminate()
                except psutil.Error:
                    pass
            try:
                root.terminate()
            except psutil.Error:
                pass
            try:
                root.wait(timeout=10)
            except psutil.Error:
                try:
                    root.kill()
                except psutil.Error:
                    pass
        except Exception:
            try:
                self.process.terminate()
                self.process.wait(timeout=10)
            except Exception:
                try:
                    self.process.kill()
                except Exception:
                    pass
        finally:
            if self.log_handle is not None:
                self.log_handle.close()
                self.log_handle = None


class MPDChild:
    """Run the repository's production MPD simulator for this profile."""

    def __init__(
        self,
        host: str,
        process_log_path: Path,
        protocol_log_path: Path,
    ):
        self.host = host
        self.process_log_path = process_log_path
        self.protocol_log_path = protocol_log_path
        self.process: subprocess.Popen[Any] | None = None
        self.log_handle = None
        self.exit_code: int | None = None
        self.terminated_by_runner = False

    def start(self) -> None:
        env = os.environ.copy()
        env["CCMS_IP"] = self.host
        # logging_api appends .log to this base path.
        env["MPD_LOG_FILE"] = str(self.protocol_log_path.with_suffix(""))
        self.log_handle = self.process_log_path.open("w", encoding="utf-8")
        self.process = subprocess.Popen(
            [sys.executable, str(SIMULATION_ROOT / "MPD.py")],
            cwd=str(REPO_ROOT),
            env=env,
            stdout=self.log_handle,
            stderr=subprocess.STDOUT,
        )

    def stop(self) -> None:
        if self.process is None:
            return
        try:
            if self.process.poll() is None:
                self.terminated_by_runner = True
                try:
                    self.process.terminate()
                    self.process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    try:
                        self.process.kill()
                    except OSError:
                        pass
                    try:
                        self.process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        pass
                except OSError:
                    # Another shutdown path may have already ended the child.
                    pass
            if self.process.returncode is None:
                self.process.poll()
            self.exit_code = self.process.returncode
        finally:
            if self.log_handle is not None:
                self.log_handle.close()
                self.log_handle = None


class FlowControlLogWatcher:
    """Observe FlowControl and MPD logs without opening MPD ports.

    Connecting to 20041/20042 from the test would occupy the server socket and
    would no longer be a real-circuit test. Simulator readiness is observed
    from MPD's Config ACK log; physical-device readiness comes from
    FlowControl connection events.
    """

    _EVENTS = (
        ("fc_listening", "FC Task Listening"),
        ("esp_connected", "MPD Connected"),
        ("esp_ready", "Connection MPD Ready"),
        ("esp_configured", "Config |"),
        ("connection_error", "ConnectionAbortedError"),
        ("algorithm_error", "run_algorithm failed"),
        ("main_error", "Main function failed"),
    )

    def __init__(self, paths: list[Path], serialboard_ids: set[str]):
        self.paths = paths
        self.serialboard_ids = serialboard_ids
        self.stop_event = threading.Event()
        self.events: list[dict[str, str]] = []
        self._positions: dict[Path, int] = {}
        self._lock = threading.Lock()
        self.thread = threading.Thread(
            target=self._run,
            name="flowcontrol-log-watcher",
            daemon=True,
        )

    def start(self) -> None:
        for path in self.paths:
            try:
                self._positions[path] = path.stat().st_size
            except FileNotFoundError:
                self._positions[path] = 0
        self.thread.start()

    def _record_line(self, path: Path, line: str) -> None:
        for event_name, marker in self._EVENTS:
            if marker not in line:
                continue
            matched_ids = [
                serialboard_id
                for serialboard_id in self.serialboard_ids
                if f"[{serialboard_id}]" in line
                or (
                    event_name == "esp_configured"
                    and f" | {serialboard_id} |" in line
                )
            ]
            if not matched_ids and event_name not in {
                "connection_error",
                "algorithm_error",
                "main_error",
            }:
                continue
            with self._lock:
                self.events.append(
                    {
                        "event": event_name,
                        "serialboard_id": matched_ids[0] if matched_ids else "",
                        "wall_time": line[:23],
                        "source": str(path),
                        "line": line.rstrip("\r\n"),
                    }
                )

    def _run(self) -> None:
        while not self.stop_event.is_set():
            for path in self.paths:
                try:
                    size = path.stat().st_size
                except FileNotFoundError:
                    continue
                position = self._positions.get(path, 0)
                if size < position:
                    position = 0
                try:
                    with path.open("r", encoding="utf-8", errors="replace") as handle:
                        handle.seek(position)
                        for line in handle:
                            self._record_line(path, line)
                        self._positions[path] = handle.tell()
                except (OSError, UnicodeError):
                    continue
            self.stop_event.wait(0.2)

    def stop(self) -> None:
        self.stop_event.set()
        if self.thread.is_alive():
            self.thread.join(timeout=3)

    def snapshot(self) -> list[dict[str, str]]:
        with self._lock:
            return list(self.events)

    def count(self, event_name: str, serialboard_id: str | None = None) -> int:
        with self._lock:
            return sum(
                1
                for event in self.events
                if event["event"] == event_name
                and (
                    serialboard_id is None
                    or event["serialboard_id"] == serialboard_id
                )
            )

    def ready_ids(self) -> set[str]:
        with self._lock:
            return {
                event["serialboard_id"]
                for event in self.events
                if event["event"] in {"esp_ready", "esp_configured"}
                and event["serialboard_id"]
            }

    def connected_ids(self) -> set[str]:
        """Return MPDs that established a FlowControl TCP connection."""
        with self._lock:
            return {
                event["serialboard_id"]
                for event in self.events
                if event["event"] == "esp_connected"
                and event["serialboard_id"]
            }


class ProfileRunner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.mapping = MappingModel(Path(args.mapping).resolve())
        self.builder = self.mapping.xml_builder()
        self.case = args.case
        self.is_real = self.case == "real-mpd-rack21"
        self.storehouses = [21] if self.is_real else self.mapping.storehouses[:84]
        if not self.is_real and len(self.storehouses) != 84:
            raise ValueError("The simulator profiles require exactly 84 racks")
        if self.is_real and 21 not in self.mapping.storehouses:
            raise ValueError("ServerMap.csv does not contain StoreHouse 21")

        self.target_devices = [
            device
            for storehouse_id in self.storehouses
            for device in self.mapping.devices_for(storehouse_id)
        ]
        self.channel = CCSChannel(args.ccs_host, args.ccs_port)
        self.ccms = None
        self.MPD: MPDChild | None = None
        self.monitor: HostResourceMonitor | None = None
        self.samples: list[dict[str, Any]] = []
        self.errors: list[str] = []
        self.frames = []
        self.remote_battery_events: list[dict[str, Any]] = []
        self.battery_mode_cycles: list[dict[str, Any]] = []
        self.watcher = FlowControlLogWatcher(
            [REPO_ROOT / "logs" / "FlowControl.log", REPO_ROOT / "logs" / "ccms.log"],
            {device.serialboard_id for device in self.target_devices},
        )
        self.run_start = utc_now()
        self.run_end = self.run_start
        self.run_id = args.run_id or utc_now().strftime("%Y%m%dT%H%M%SZ")
        self.evidence_dir = Path(args.output_dir).resolve() / self.run_id
        self.evidence_dir.mkdir(parents=True, exist_ok=True)
        if not self.is_real:
            self.MPD = MPDChild(
                args.mpd_host,
                self.evidence_dir / "MPD_process.log",
                self.evidence_dir / "MPD_protocol.log",
            )
            self.watcher.paths.append(
                self.evidence_dir / "MPD_protocol.log"
            )
        self.startup_success_count = 0
        self.channel_started = False
        self.watcher_started = False
        self.monitor_started = False

    def _preflight(self) -> None:
        """Reject stale services before the CCMS startup can clear SQL state."""
        conflicts: list[str] = []

        if self.args.start_ccms:
            ccms_script = (CORE_ROOT / "main" / "ccms.py").resolve()
            for process in psutil.process_iter(
                ["pid", "cmdline", "cwd"]
            ):
                try:
                    if process.pid == os.getpid():
                        continue
                    cwd = Path(process.info.get("cwd") or REPO_ROOT)
                    command_paths = []
                    for token in process.info.get("cmdline") or []:
                        try:
                            candidate = Path(token)
                            if not candidate.is_absolute():
                                candidate = cwd / candidate
                            command_paths.append(candidate.resolve())
                        except (OSError, RuntimeError):
                            continue
                    if ccms_script in command_paths:
                        conflicts.append(
                            f"CCMS process PID {process.pid} is already running"
                        )
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    continue

        required_ports = {device.port for device in self.target_devices}
        listeners: list[tuple[int, int, str]] = []
        try:
            connections = psutil.net_connections(kind="tcp")
        except (psutil.AccessDenied, OSError) as exc:
            raise RuntimeError(
                "Cannot inspect local TCP listeners safely; run the profile "
                f"with permission to query socket owners ({exc})"
            ) from exc

        attached_ccms_pids: set[int] = set()
        if self.args.ccms_pid:
            try:
                attached_ccms = psutil.Process(self.args.ccms_pid)
                attached_ccms_pids.add(attached_ccms.pid)
                attached_ccms_pids.update(
                    process.pid for process in attached_ccms.children(recursive=True)
                )
            except psutil.Error as exc:
                conflicts.append(
                    f"Cannot inspect attached CCMS PID {self.args.ccms_pid}: {exc}"
                )

        for connection in connections:
            if connection.status != psutil.CONN_LISTEN or not connection.laddr:
                continue
            pid = connection.pid or 0
            try:
                process_name = psutil.Process(pid).name() if pid else "unknown"
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                process_name = "unknown"
            if (
                connection.laddr.port in required_ports
                and pid not in attached_ccms_pids
            ):
                listeners.append((connection.laddr.port, pid, process_name))
            if connection.laddr.port == self.args.ccs_port and pid != os.getpid():
                conflicts.append(
                    f"CCS port {self.args.ccs_port} is already listening "
                    f"(PID {pid}, {process_name})"
                )

        if listeners:
            preview = ", ".join(
                f"{port} (PID {pid}, {name})"
                for port, pid, name in sorted(listeners)[:12]
            )
            more = len(listeners) - 12
            if more > 0:
                preview += f", and {more} more"
            conflicts.append(
                "FlowControl ports are already listening: " + preview
            )

        if conflicts:
            raise RuntimeError(
                "Preflight failed before CCMS startup or database changes: "
                + "; ".join(conflicts)
                + ". Resolve each listed conflict before retrying. "
                "Use -CCMSPid only when intentionally attaching to an "
                "existing idle CCMS instance."
            )

    def _start_services(self) -> None:
        self.channel.start()
        self.channel_started = True
        self.watcher.start()
        self.watcher_started = True
        if self.MPD is not None:
            self.MPD.start()
        self.ccms = CCMSChild(
            self.args,
            self.evidence_dir / "ccms_process.log",
        )
        self.ccms.start()
        if self.args.ccms_pid:
            root_pid = self.args.ccms_pid
        elif self.ccms.process is not None:
            root_pid = self.ccms.process.pid
        else:
            root_pid = None
        self.monitor = HostResourceMonitor(root_pid)
        self.monitor.start()
        self.monitor_started = True
        self.channel.wait_connected(
            self.args.ccs_ready_timeout_seconds,
            progress_callback=lambda message: print(message, flush=True),
        )

    def _build_request(
        self,
        operation: str,
        storehouse_id: int,
        transaction_id: str,
        trx_id: str,
        step: int | None = None,
    ) -> bytes:
        if operation == "W2002":
            return self.builder.create_request_w2002_xml(
                "StoreHouseStatusRequest",
                transaction_id,
                trx_id,
                storehouse_id,
            )
        if operation == "W2003":
            if step is None:
                raise ValueError("W2003 requires a step")
            return self.builder.create_request_w2003_xml(
                "StoreHouseStepCheckRequest",
                transaction_id,
                trx_id,
                storehouse_id,
                step,
            )
        if operation == "W2004":
            return self.builder.create_request_w2004_xml(
                "StoreHouseNGCheckRequest",
                transaction_id,
                trx_id,
                storehouse_id,
            )
        raise ValueError(f"Unsupported operation: {operation}")

    def _send_command(
        self,
        operation: str,
        storehouse_id: int,
        phase: str,
        step: int | None = None,
        active_tasks_before: int | None = None,
    ) -> dict[str, Any]:
        transaction_id = f"PROFILE-{operation}-[R{storehouse_id}]-{uuid.uuid4().hex[:12]}"
        trx_id = f"PROFILE-TRX-{uuid.uuid4().hex[:12]}"
        payload = self._build_request(
            operation,
            storehouse_id,
            transaction_id,
            trx_id,
            step,
        )
        started_ns = time.perf_counter_ns()
        start_wall = utc_now()
        sample: dict[str, Any] = {
            "case": self.case,
            "phase": phase,
            "operation": operation,
            "storehouse_id": storehouse_id,
            "transaction_id": transaction_id,
            "start_wall_time": iso_time(start_wall),
            "active_tasks_before": active_tasks_before,
            "success": False,
            "return_code": "",
            "reply_name": "",
            "error": "",
        }
        try:
            after_sequence = self.channel.send(payload)
            frame = self.channel.wait_for(
                {expected_reply(operation)},
                after_sequence=after_sequence,
                timeout=self.args.command_timeout_seconds,
                transaction_id=transaction_id,
                progress_callback=(
                    lambda message: print(
                        f"[{self.case}] StoreHouse [R{storehouse_id}]: {message}",
                        flush=True,
                    )
                ),
            )
            sample.update(
                {
                    "end_wall_time": frame.wall_time,
                    "latency_ms": round(
                        (frame.monotonic_ns - started_ns) / 1_000_000,
                        6,
                    ),
                    "success": frame.return_code in ("", "0"),
                    "return_code": frame.return_code,
                    "reply_name": frame.message_name,
                }
            )
            if not sample["success"]:
                sample["error"] = f"ReturnCode={frame.return_code}"
                self.errors.append(
                    f"{operation} StoreHouse [R{storehouse_id}]: "
                    f"ReturnCode={frame.return_code}"
                )
        except Exception as exc:  # pragma: no cover - external process diagnostic
            sample.update(
                {
                    "end_wall_time": iso_time(utc_now()),
                    "latency_ms": round(
                        (time.perf_counter_ns() - started_ns) / 1_000_000,
                        6,
                    ),
                    "error": f"{type(exc).__name__}: {exc}",
                }
            )
            self.errors.append(
                f"{operation} StoreHouse [R{storehouse_id}]: {type(exc).__name__}: {exc}"
            )
        self.samples.append(sample)
        print(
            f"[{phase}] StoreHouse [R{storehouse_id}] "
            f"success={sample['success']} "
            f"latency_ms={sample.get('latency_ms')}",
            flush=True,
        )
        return sample

    def _run_simulator_startup(self) -> None:
        if self.case == "simulator-extreme":
            # This is intentionally no-cool-down.  The default concurrency is
            # one so that the reference 19.88 s ramp-up case remains
            # reproducible; pass --startup-concurrency 84 for a true CCS burst.
            concurrency = self.args.startup_concurrency
            delay = 0.0
        else:
            concurrency = 1
            delay = self.args.stable_inter_request_delay_seconds

        if concurrency <= 1:
            for index, storehouse_id in enumerate(self.storehouses):
                sample = self._send_command(
                    "W2002",
                    storehouse_id,
                    phase="startup-ramp",
                    active_tasks_before=index * 2,
                )
                if self.case == "simulator-stable":
                    if not sample["success"]:
                        raise RuntimeError(
                            "W2002 failed for StoreHouse "
                            f"[R{storehouse_id}]; CPU stability gate cannot "
                            "continue to the next rack"
                        )
                    self._wait_for_cpu_stability(sample)
                if delay > 0 and index + 1 < len(self.storehouses):
                    time.sleep(delay)
            return

        # Concurrent startup is an optional stronger variant of the extreme
        # profile.  Each request has a unique transaction ID, and CCSChannel
        # matches replies by that ID.
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            futures = {
                executor.submit(
                    self._send_command,
                    "W2002",
                    storehouse_id,
                    "startup-burst",
                    None,
                    None,
                ): storehouse_id
                for storehouse_id in self.storehouses
            }
            for future in as_completed(futures):
                future.result()

    def _wait_for_cpu_stability(self, sample: dict[str, Any]) -> None:
        if self.monitor is None:
            raise RuntimeError("CPU monitor is unavailable for stable startup")

        monitor_start = len(self.monitor.samples)
        window_count = max(
            3,
            math.ceil(
                self.args.stable_cpu_window_seconds / self.monitor.interval
            )
            + 1,
        )
        deadline = time.monotonic() + self.args.stable_cpu_timeout_seconds
        started = time.monotonic()
        previous_mean: float | None = None
        mean_cpu: float | None = None
        delta_cpu: float | None = None
        allowed_delta: float | None = None
        while time.monotonic() < deadline:
            observed = list(self.monitor.samples[monitor_start:])
            if len(observed) >= window_count * 2:
                previous_window = observed[-window_count * 2 : -window_count]
                current_window = observed[-window_count:]
                previous_mean = statistics.mean(
                    float(row["process_cpu_percent"])
                    for row in previous_window
                )
                mean_cpu = statistics.mean(
                    float(row["process_cpu_percent"]) for row in current_window
                )
                delta_cpu = abs(mean_cpu - previous_mean)
                allowed_delta = max(
                    5.0,
                    abs(mean_cpu)
                    * self.args.stable_cpu_max_range_percent
                    / 100.0,
                )
                if delta_cpu <= allowed_delta:
                    wait_ms = round((time.monotonic() - started) * 1000, 3)
                    sample.update(
                        {
                            "cpu_stable": True,
                            "cpu_stability_wait_ms": wait_ms,
                            "cpu_previous_window_mean_percent": round(
                                previous_mean, 3
                            ),
                            "cpu_window_mean_percent": round(mean_cpu, 3),
                            "cpu_window_delta_percent": round(delta_cpu, 3),
                            "cpu_window_allowed_delta_percent": round(
                                allowed_delta, 3
                            ),
                        }
                    )
                    print(
                        f"[cpu-stability] StoreHouse "
                        f"{sample['storehouse_id']} stable after "
                        f"{wait_ms / 1000:.1f}s; "
                        f"previous_mean={previous_mean:.1f}% "
                        f"current_mean={mean_cpu:.1f}% "
                        f"delta={delta_cpu:.1f}% "
                        f"allowed={allowed_delta:.1f}%",
                        flush=True,
                    )
                    return
            time.sleep(min(0.2, max(0.0, deadline - time.monotonic())))

        wait_ms = round((time.monotonic() - started) * 1000, 3)
        sample.update(
            {
                "cpu_stable": False,
                "cpu_stability_wait_ms": wait_ms,
                "cpu_previous_window_mean_percent": (
                    round(previous_mean, 3) if previous_mean is not None else None
                ),
                "cpu_window_mean_percent": (
                    round(mean_cpu, 3) if mean_cpu is not None else None
                ),
                "cpu_window_delta_percent": (
                    round(delta_cpu, 3) if delta_cpu is not None else None
                ),
                "cpu_window_allowed_delta_percent": (
                    round(allowed_delta, 3)
                    if allowed_delta is not None
                    else None
                ),
            }
        )
        raise TimeoutError(
            "CPU did not stabilize after W2002 for StoreHouse "
            f"{sample['storehouse_id']} within "
            f"{self.args.stable_cpu_timeout_seconds:g}s"
        )

    def _wait_for_simulator_configuration(self) -> None:
        expected_ids = {
            device.serialboard_id for device in self.target_devices
        }
        deadline = time.monotonic() + self.args.device_ready_timeout_seconds
        while time.monotonic() < deadline:
            if self.MPD is not None and self.MPD.process is not None:
                exit_code = self.MPD.process.poll()
                if exit_code is not None:
                    raise RuntimeError(
                        "MPD.py exited before all MPD tasks connected "
                        f"(exit code {exit_code}); see "
                        f"{self.MPD.protocol_log_path}"
                    )
            if expected_ids.issubset(self.watcher.ready_ids()):
                return
            time.sleep(0.2)
        missing = sorted(expected_ids - self.watcher.ready_ids())
        raise TimeoutError(
            "MPD.py simulator did not acknowledge Config for all "
            "FlowControl tasks: "
            f"{missing[:20]}"
        )

    def _run_steady_workload(self) -> None:
        if self.args.steady_duration_seconds <= 0:
            return
        print(
            f"Waiting {self.args.stable_warmup_seconds}s before steady workload",
            flush=True,
        )
        time.sleep(self.args.stable_warmup_seconds)
        deadline = time.monotonic() + self.args.steady_duration_seconds
        next_query = time.monotonic()
        query_index = 0
        while time.monotonic() < deadline:
            now = time.monotonic()
            if now >= next_query:
                storehouse_id = self.storehouses[query_index % len(self.storehouses)]
                self._send_command(
                    "W2004",
                    storehouse_id,
                    phase="steady-workload",
                    active_tasks_before=168,
                )
                query_index += 1
                next_query = now + self.args.steady_query_interval_seconds
            time.sleep(0.01)

    def _run_real_mpd(self) -> None:
        serialboard_ids = sorted(device.serialboard_id for device in self.target_devices)
        ports = ", ".join(
            f"{device.serialboard_id}=20000+{device.protectboard_id[4:7]}"
            for device in self.target_devices
        )
        print(
            "Waiting for external physical MPDs; this test will not start "
            f"MPD.py. Expected ports: {ports}",
            flush=True,
        )
        api: RemoteBatteryModeAPI | None = None
        try:
            api = RemoteBatteryModeAPI(
                self.args.remote_mode_uri,
                profile=self.args.remote_mode_profile,
            )
            api.remote._pyroTimeout = self.args.remote_mode_timeout_seconds
            self._call_remote_battery_mode(
                "connect_devices", api.connect_devices, cycle_number=0
            )

            for cycle_number in range(1, self.args.battery_mode_cycle_count + 1):
                cycle_started_at = iso_time(utc_now())
                cycle_started = time.perf_counter()
                connected_events_before = self.watcher.count("esp_connected")
                cycle: dict[str, Any] = {
                    "cycle_number": cycle_number,
                    "started_at": cycle_started_at,
                    "settle_seconds": self.args.battery_entry_settle_seconds,
                    "w2002_performed": cycle_number == 1,
                    "w2002_success": None,
                    "w2002_latency_ms": None,
                    "tcp_connected_ids": [],
                    "new_tcp_connect_events": 0,
                    "success": False,
                    "error": "",
                }
                entry_attempted = False
                exit_succeeded = False
                try:
                    entry_attempted = True
                    self._call_remote_battery_mode(
                        "mode_battery_entry",
                        api.mode_battery_entry,
                        cycle_number=cycle_number,
                    )
                    if self.args.battery_entry_settle_seconds > 0:
                        time.sleep(self.args.battery_entry_settle_seconds)

                    if cycle_number == 1:
                        sample = self._send_command(
                            "W2002",
                            21,
                            phase="external-mpd-rack21",
                            active_tasks_before=0,
                        )
                        cycle["w2002_success"] = sample["success"]
                        cycle["w2002_latency_ms"] = sample.get("latency_ms")
                        if not sample["success"]:
                            raise RuntimeError(
                                "Rack 21 W2002 did not receive a successful reply"
                            )

                        deadline = (
                            time.monotonic()
                            + self.args.external_ready_wait_seconds
                        )
                        expected_ids = set(serialboard_ids)
                        while time.monotonic() < deadline:
                            connected = self.watcher.connected_ids()
                            if expected_ids.issubset(connected):
                                break
                            time.sleep(0.2)
                        missing = sorted(
                            expected_ids - self.watcher.connected_ids()
                        )
                        if missing:
                            raise TimeoutError(
                                "External MPD connection timeout; missing "
                                + ", ".join(missing)
                            )

                    connected_ids = sorted(self.watcher.connected_ids())
                    cycle["tcp_connected_ids"] = [
                        serialboard_id
                        for serialboard_id in serialboard_ids
                        if serialboard_id in connected_ids
                    ]
                    cycle["new_tcp_connect_events"] = max(
                        0,
                        self.watcher.count("esp_connected")
                        - connected_events_before,
                    )
                    self._call_remote_battery_mode(
                        "mode_battery_exit",
                        api.mode_battery_exit,
                        cycle_number=cycle_number,
                    )
                    exit_succeeded = True
                    cycle["success"] = (
                        set(cycle["tcp_connected_ids"]) == set(serialboard_ids)
                    )
                    if not cycle["success"]:
                        raise RuntimeError(
                            "One or more Rack 21 MPDs were not connected"
                        )
                except Exception as exc:
                    cycle["error"] = f"{type(exc).__name__}: {exc}"
                    self.errors.append(
                        f"Battery mode cycle {cycle_number}: {cycle['error']}"
                    )
                finally:
                    if entry_attempted and not exit_succeeded:
                        try:
                            self._call_remote_battery_mode(
                                "mode_battery_exit",
                                api.mode_battery_exit,
                                cycle_number=cycle_number,
                            )
                            exit_succeeded = True
                        except Exception as exc:
                            cleanup_error = (
                                "RemoteBatteryModeAPI mode_battery_exit cleanup "
                                f"failed: {type(exc).__name__}: {exc}"
                            )
                            cycle["error"] = "; ".join(
                                part
                                for part in (cycle["error"], cleanup_error)
                                if part
                            )
                            self.errors.append(cleanup_error)
                    cycle["exit_succeeded"] = exit_succeeded
                    cycle["completed_at"] = iso_time(utc_now())
                    cycle["elapsed_ms"] = round(
                        (time.perf_counter() - cycle_started) * 1000, 3
                    )
                    self.battery_mode_cycles.append(cycle)
                    print(
                        f"[battery-cycle] {cycle_number}/"
                        f"{self.args.battery_mode_cycle_count} "
                        f"success={cycle['success']} "
                        f"elapsed_ms={cycle['elapsed_ms']}",
                        flush=True,
                    )
                if not cycle["success"]:
                    break
        finally:
            if api is not None:
                api.close()

    def _call_remote_battery_mode(
        self,
        operation: str,
        action,
        cycle_number: int | None = None,
    ) -> Any:
        started_at = iso_time(utc_now())
        started = time.perf_counter()
        result: Any = None
        error = ""
        try:
            result = action()
            if not result:
                error = "API returned a falsy result"
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"

        elapsed_ms = round((time.perf_counter() - started) * 1000, 3)
        event = {
            "operation": operation,
            "cycle_number": cycle_number,
            "started_at": started_at,
            "completed_at": iso_time(utc_now()),
            "elapsed_ms": elapsed_ms,
            "success": not error,
            "result": json.dumps(result, ensure_ascii=False, default=str)[:2000],
            "error": error,
        }
        self.remote_battery_events.append(event)
        print(
            f"[remote-battery-mode] {operation} success={event['success']} "
            f"elapsed_ms={elapsed_ms}"
            + (f" error={error}" if error else ""),
            flush=True,
        )
        if error:
            raise RuntimeError(
                f"RemoteBatteryModeAPI {operation} failed: {error}"
            )
        return result

    def _write_frames(self) -> None:
        with (self.evidence_dir / "ccs_frames.jsonl").open(
            "w", encoding="utf-8"
        ) as handle:
            for frame in self.channel.frames:
                handle.write(
                    json.dumps(
                        {
                            "sequence": frame.sequence,
                            "wall_time": frame.wall_time,
                            "message_name": frame.message_name,
                            "transaction_id": frame.transaction_id,
                            "trx_id": frame.trx_id,
                            "return_code": frame.return_code,
                            "payload": frame.payload.decode(
                                "utf-8", errors="replace"
                            ),
                        },
                        ensure_ascii=False,
                    )
                    + "\n"
                )

    def _write_samples(self) -> None:
        path = self.evidence_dir / "samples.csv"
        fieldnames = sorted({key for sample in self.samples for key in sample})
        if not fieldnames:
            fieldnames = ["case", "phase", "operation", "success", "error"]
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(self.samples)

    def _write_host_metrics(self) -> dict[str, Any]:
        if self.monitor is None:
            return {}
        with (self.evidence_dir / "host_metrics.csv").open(
            "w", newline="", encoding="utf-8"
        ) as handle:
            rows = self.monitor.samples
            if rows:
                writer = csv.DictWriter(handle, fieldnames=sorted(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
        return self.monitor.summary()

    def _build_summary(self, host_summary: dict[str, Any]) -> dict[str, Any]:
        startup_samples = [
            sample
            for sample in self.samples
            if sample.get("phase") in {"startup-ramp", "startup-burst", "external-mpd-rack21"}
        ]
        steady_samples = [
            sample
            for sample in self.samples
            if sample.get("phase") == "steady-workload"
        ]
        external_events = self.watcher.snapshot()
        ready_ids = sorted(self.watcher.ready_ids())
        connected_ids = sorted(self.watcher.connected_ids())
        simulator_diagnostics = {
            "implementation": (
                "core/simulation/MPD.py"
                if self.MPD is not None
                else None
            ),
            "configured_device_count": len(ready_ids),
            "terminated_by_runner": (
                self.MPD.terminated_by_runner
                if self.MPD is not None
                else None
            ),
            "process_log": (
                self.MPD.process_log_path.name
                if self.MPD is not None
                else None
            ),
            "protocol_log": (
                self.MPD.protocol_log_path.name
                if self.MPD is not None
                else None
            ),
            "process_exit_code": (
                self.MPD.exit_code
                if self.MPD is not None
                and not self.MPD.terminated_by_runner
                else None
            ),
            "process_exit_code_on_stop": (
                self.MPD.exit_code
                if self.MPD is not None
                and self.MPD.terminated_by_runner
                else None
            ),
        }
        stable_cpu_samples = [
            sample
            for sample in startup_samples
            if sample.get("cpu_stable") is not None
        ]
        test_info = PROFILE_TEST_INFO[self.case]
        expected_startup_count = 1 if self.is_real else len(self.storehouses)
        observed_startup_count = len(startup_samples)
        expected_device_count = len(self.target_devices)
        observed_device_count = (
            len(connected_ids) if self.is_real else len(ready_ids)
        )
        expected_battery_cycles = (
            self.args.battery_mode_cycle_count if self.is_real else 0
        )
        expected_remote_api_actions = (
            1 + 2 * expected_battery_cycles if self.is_real else 0
        )
        observed_remote_api_actions = len(self.remote_battery_events)
        successful_remote_api_actions = sum(
            event["success"] for event in self.remote_battery_events
        )
        successful_battery_cycles = sum(
            cycle["success"] for cycle in self.battery_mode_cycles
        )
        remote_action_summary = {}
        for operation in sorted(
            {event["operation"] for event in self.remote_battery_events}
        ):
            action_events = [
                event
                for event in self.remote_battery_events
                if event["operation"] == operation
            ]
            latencies = [float(event["elapsed_ms"]) for event in action_events]
            remote_action_summary[operation] = {
                "count": len(action_events),
                "success": sum(event["success"] for event in action_events),
                "errors": sum(not event["success"] for event in action_events),
                "mean_ms": (
                    round(statistics.mean(latencies), 3) if latencies else None
                ),
                "p50_ms": percentile(latencies, 0.50),
                "p95_ms": percentile(latencies, 0.95),
                "p99_ms": percentile(latencies, 0.99),
                "max_ms": round(max(latencies), 3) if latencies else None,
            }
        stable_gate_complete = (
            self.case != "simulator-stable"
            or sum(sample.get("cpu_stable") is True for sample in stable_cpu_samples)
            == len(self.storehouses)
        )
        coverage = {
            "startup_requests_expected": expected_startup_count,
            "startup_requests_observed": observed_startup_count,
            "devices_expected": expected_device_count,
            "devices_observed": observed_device_count,
            "remote_battery_api_actions_expected": expected_remote_api_actions,
            "remote_battery_api_actions_observed": observed_remote_api_actions,
            "remote_battery_api_actions_succeeded": successful_remote_api_actions,
            "battery_mode_cycles_expected": expected_battery_cycles,
            "battery_mode_cycles_observed": len(self.battery_mode_cycles),
            "battery_mode_cycles_succeeded": successful_battery_cycles,
            "stable_cpu_gate_expected": (
                len(self.storehouses)
                if self.case == "simulator-stable"
                else 0
            ),
            "stable_cpu_gate_observed": sum(
                sample.get("cpu_stable") is True
                for sample in stable_cpu_samples
            ),
            "complete": (
                observed_startup_count == expected_startup_count
                and observed_device_count == expected_device_count
                and observed_remote_api_actions == expected_remote_api_actions
                and successful_remote_api_actions == expected_remote_api_actions
                and len(self.battery_mode_cycles) == expected_battery_cycles
                and successful_battery_cycles == expected_battery_cycles
                and stable_gate_complete
            ),
        }
        external_connected = any(
            event["event"] == "esp_connected"
            for event in external_events
        )
        if (
            self.case == "real-mpd-rack21"
            and startup_samples
            and not any(sample.get("success") for sample in startup_samples)
            and not external_connected
        ):
            status = "WAITING_FOR_EXTERNAL_MPD"
        elif self.errors:
            status = "FAIL"
        elif not coverage["complete"]:
            status = "INCOMPLETE"
        else:
            status = "PASS"
        return {
            "status": status,
            "case": self.case,
            "test_id": test_info["test_id"],
            "test_name": test_info["test_name"],
            "test_purpose": test_info["purpose"],
            "coverage": coverage,
            "configuration": {
                "ccs_host": self.args.ccs_host,
                "ccs_port": self.args.ccs_port,
                "mpd_host": self.args.mpd_host,
                "measurement_rate_hz": self.args.measurement_rate_hz,
                "measurement_write_interval_seconds": self.args.meas_write_interval,
                "startup_concurrency": self.args.startup_concurrency,
                "stable_inter_request_delay_seconds": (
                    self.args.stable_inter_request_delay_seconds
                ),
                "stable_cpu_window_seconds": self.args.stable_cpu_window_seconds,
                "stable_cpu_max_range_percent": (
                    self.args.stable_cpu_max_range_percent
                ),
                "stable_cpu_timeout_seconds": (
                    self.args.stable_cpu_timeout_seconds
                ),
                "stable_warmup_seconds": self.args.stable_warmup_seconds,
                "steady_duration_seconds": self.args.steady_duration_seconds,
                "steady_query_interval_seconds": (
                    self.args.steady_query_interval_seconds
                ),
                "battery_mode_cycle_count": self.args.battery_mode_cycle_count,
            },
            "device_mode": (
                "external_physical_mpd"
                if self.is_real
                else "production_MPD_simulator"
            ),
            "rack_count": 1 if self.is_real else 84,
            "task_count": 2 if self.is_real else 168,
            "storehouses": self.storehouses,
            "target_devices": [
                {
                    "storehouse_id": device.storehouse_id,
                    "serialboard_id": device.serialboard_id,
                    "protectboard_id": device.protectboard_id,
                    "flowcontrol_port": device.port,
                }
                for device in self.target_devices
            ],
            "startup": latency_summary(startup_samples),
            "steady_workload": latency_summary(steady_samples),
            "reference_values_ms": {
                "extreme_full_scale_reference": REFERENCE_EXTREME_MS,
                "stable_reference": REFERENCE_STABLE_MS,
                "note": "Reference values are not substituted for measured values.",
            },
            "external_mpd": {
                "connected_serialboard_ids": connected_ids if self.is_real else [],
                "ready_serialboard_ids": ready_ids if self.is_real else [],
                "expected_serialboard_ids": (
                    sorted(device.serialboard_id for device in self.target_devices)
                    if self.is_real
                    else []
                ),
                "all_expected_connected": (
                    set(
                        device.serialboard_id
                        for device in self.target_devices
                    ).issubset(connected_ids)
                    if self.is_real
                    else False
                ),
                "event_count": len(external_events),
                "events_file": "external_mpd_events.jsonl",
            },
            "remote_battery_mode": (
                {
                    "api": "RemoteBatteryModeAPI",
                    "profile": self.args.remote_mode_profile,
                    "entry_settle_seconds": (
                        self.args.battery_entry_settle_seconds
                    ),
                    "cycle_count_expected": expected_battery_cycles,
                    "cycle_count_completed": len(self.battery_mode_cycles),
                    "cycle_summary": latency_summary(self.battery_mode_cycles),
                    "action_summary": remote_action_summary,
                    "successful_api_calls": sum(
                        event["success"]
                        for event in self.remote_battery_events
                    ),
                    "action_count": len(self.remote_battery_events),
                    "connect_devices_status": self._remote_connect_status(),
                    "reported_disconnected_instruments": (
                        self._remote_disconnected_instruments()
                    ),
                    "events_file": "battery_mode_events.jsonl",
                    "cycle_events_file": "battery_cycles.csv",
                    "events": self.remote_battery_events,
                    "cycles": self.battery_mode_cycles,
                }
                if self.is_real
                else None
            ),
            "simulator_diagnostics": simulator_diagnostics,
            "cpu_stability": {
                "criterion": (
                    "absolute difference between adjacent averaged CPU windows "
                    "<= max(5 percentage points, current window mean CPU * "
                    "configured max range percent)"
                ),
                "window_seconds": self.args.stable_cpu_window_seconds,
                "max_range_percent": self.args.stable_cpu_max_range_percent,
                "timeout_seconds": self.args.stable_cpu_timeout_seconds,
                "rack_count_stable": sum(
                    sample.get("cpu_stable") is True
                    for sample in stable_cpu_samples
                ),
                "rack_count_checked": len(stable_cpu_samples),
                "mean_wait_ms": (
                    round(
                        statistics.mean(
                            float(sample["cpu_stability_wait_ms"])
                            for sample in stable_cpu_samples
                        ),
                        3,
                    )
                    if stable_cpu_samples
                    else None
                ),
                "max_wait_ms": (
                    round(
                        max(
                            float(sample["cpu_stability_wait_ms"])
                            for sample in stable_cpu_samples
                        ),
                        3,
                    )
                    if stable_cpu_samples
                    else None
                ),
                "mean_window_cpu_percent": (
                    round(
                        statistics.mean(
                            float(sample["cpu_window_mean_percent"])
                            for sample in stable_cpu_samples
                            if sample.get("cpu_window_mean_percent") is not None
                        ),
                        3,
                    )
                    if any(
                        sample.get("cpu_window_mean_percent") is not None
                        for sample in stable_cpu_samples
                    )
                    else None
                ),
                "maximum_window_delta_percent": (
                    round(
                        max(
                            float(sample["cpu_window_delta_percent"])
                            for sample in stable_cpu_samples
                            if sample.get("cpu_window_delta_percent") is not None
                        ),
                        3,
                    )
                    if any(
                        sample.get("cpu_window_delta_percent") is not None
                        for sample in stable_cpu_samples
                    )
                    else None
                ),
            },
            "host": host_summary,
            "run_start": iso_time(self.run_start),
            "run_end": iso_time(self.run_end),
            "errors": self.errors,
            "evidence_dir": str(self.evidence_dir),
        }

    def _remote_connect_status(self) -> dict[str, Any]:
        event = next(
            (
                event
                for event in self.remote_battery_events
                if event.get("operation") == "connect_devices"
            ),
            None,
        )
        if event is None:
            return {}
        try:
            result = json.loads(event.get("result") or "null")
        except (TypeError, json.JSONDecodeError):
            return {}
        return result if isinstance(result, dict) else {}

    def _remote_disconnected_instruments(self) -> list[str]:
        return sorted(
            name
            for name, connected in self._remote_connect_status().items()
            if connected is False
        )

    def _write_report(self, summary: dict[str, Any]) -> None:
        startup = summary["startup"]
        steady = summary["steady_workload"]
        simulator_diagnostics = summary["simulator_diagnostics"]
        lines = [
            f"# CCMS 84-Rack Test Profile: `{self.case}`",
            "",
            f"- Test ID: `{summary['test_id']}`",
            f"- Test name: {summary['test_name']}",
            f"- Purpose: {summary['test_purpose']}",
            f"- Status: `{summary['status']}`",
            f"- Device mode: `{summary['device_mode']}`",
            f"- Racks / Tasks: `{summary['rack_count']} / {summary['task_count']}`",
            f"- Coverage complete: `{summary['coverage']['complete']}`",
            f"- Startup requests: `{summary['coverage']['startup_requests_observed']}/"
            f"{summary['coverage']['startup_requests_expected']}`",
            f"- Connected/configured devices: `{summary['coverage']['devices_observed']}/"
            f"{summary['coverage']['devices_expected']}`",
            f"- Remote Battery Mode API calls: "
            f"`{summary['coverage']['remote_battery_api_actions_succeeded']}/"
            f"{summary['coverage']['remote_battery_api_actions_expected']}`",
            f"- Battery Entry/Exit cycles: "
            f"`{summary['coverage']['battery_mode_cycles_succeeded']}/"
            f"{summary['coverage']['battery_mode_cycles_expected']}`",
            f"- Run start: `{summary['run_start']}`",
            f"- Run end: `{summary['run_end']}`",
            "",
            "## Startup result",
            "",
            "| Samples | Success | P50 | P95 | P99 | Maximum |",
            "|---:|---:|---:|---:|---:|---:|",
            f"| {startup['count']} | {startup['success']} | {startup['p50_ms']} ms | "
            f"{startup['p95_ms']} ms | {startup['p99_ms']} ms | {startup['max_ms']} ms |",
            "",
            "The startup value is measured from CCS request transmission until the "
            "matching XML response is received. It is not a fabricated target value.",
            "Percentiles are descriptive; the sample count is shown and formal "
            "acceptance limits must be supplied separately.",
            "",
            "## Steady workload result",
            "",
            "| Samples | Success | P50 | P95 | P99 | Maximum |",
            "|---:|---:|---:|---:|---:|---:|",
            f"| {steady['count']} | {steady['success']} | {steady['p50_ms']} ms | "
            f"{steady['p95_ms']} ms | {steady['p99_ms']} ms | {steady['max_ms']} ms |",
            "",
            "## Reference values",
            "",
            "- Extreme reference: `19.88 s`.",
            "- Stable reference: `7.81 s`.",
            "- These values are comparison references only. The measured result above "
            "is the result used for the test conclusion.",
            "",
        ]
        if self.case == "real-mpd-rack21":
            battery_mode = summary["remote_battery_mode"]
            lines.extend(
                [
                    "## Remote Battery Mode API",
                    "",
                    f"- API: `{battery_mode['api']}`",
                    f"- Profile: `{battery_mode['profile']}`",
                    "- Sequence: `connect_devices` -> `mode_battery_entry` -> "
                    "W2002 / physical MPD connection -> `mode_battery_exit`",
                    "- Entry settle time: "
                    f"`{battery_mode['entry_settle_seconds']} s`",
                    f"- Successful API calls: `{battery_mode['successful_api_calls']}/"
                    f"{battery_mode['action_count']}`",
                    f"- Battery Entry/Exit cycles: `{battery_mode['cycle_count_completed']}/"
                    f"{battery_mode['cycle_count_expected']}`",
                ]
            )
            connect_status = battery_mode["connect_devices_status"]
            if connect_status:
                status_text = ", ".join(
                    f"{name}={str(value).lower()}"
                    for name, value in sorted(connect_status.items())
                )
                lines.append(f"- connect_devices instrument status: `{status_text}`")
            if battery_mode["reported_disconnected_instruments"]:
                lines.append(
                    "- API reported disconnected instruments: `"
                    + ", ".join(
                        battery_mode["reported_disconnected_instruments"]
                    )
                    + "`"
                )
            lines.extend(
                [
                    "",
                    "| API action | Calls | Success | Errors | Mean ms | P95 ms | Max ms |",
                    "|---|---:|---:|---:|---:|---:|---:|",
                ]
            )
            for operation, action in battery_mode["action_summary"].items():
                lines.append(
                    f"| {operation} | {action['count']} | {action['success']} | "
                    f"{action['errors']} | {action['mean_ms']} | "
                    f"{action['p95_ms']} | {action['max_ms']} |"
                )
            lines.extend(
                [
                    "",
                    f"- Cycle duration including settle: mean `{battery_mode['cycle_summary']['mean_ms']} ms`, "
                    f"P95 `{battery_mode['cycle_summary']['p95_ms']} ms`, "
                    f"maximum `{battery_mode['cycle_summary']['max_ms']} ms`.",
                    "- W2002 and the physical TCP connection are checked in cycle 1. "
                    "Later cycles repeat Battery Entry/Exit on the active Rack 21 task; "
                    "they do not create 99 additional TCP reconnect samples.",
                    "- Raw API calls: `battery_mode_events.jsonl`; raw cycle rows: "
                    "`battery_cycles.csv`.",
                    "",
                    "## External MPD connection",
                    "",
                    "MPD.py was not started.",
                    "The pass criterion is FlowControl's `MPD Connected` event "
                    "for both physical MPDs. Ready/Config events are reported separately.",
                    "",
                    "| SerialBoardID | Port | TCP connected | Protocol ready |",
                    "|---|---:|---|---|",
                ]
            )
            connected_ids = set(
                summary["external_mpd"]["connected_serialboard_ids"]
            )
            ready_ids = set(summary["external_mpd"]["ready_serialboard_ids"])
            for device in self.target_devices:
                lines.append(
                    f"| {device.serialboard_id} | {device.port} | "
                    f"{'Yes' if device.serialboard_id in connected_ids else 'No'} | "
                    f"{'Yes' if device.serialboard_id in ready_ids else 'No'} |"
                )
            lines.extend(
                [
                    "",
                    "The test observes FlowControl logs and does not open these ports "
                    "itself, so it cannot occupy the physical MPD sockets.",
                    "",
                ]
            )
        else:
            lines.extend(
                [
                    "## MPD simulator",
                    "",
                    f"- Implementation: `{simulator_diagnostics['implementation']}`",
                    f"- MPD Config ACKs observed: "
                    f"`{simulator_diagnostics['configured_device_count']}/168`",
                    f"- Protocol log: `{simulator_diagnostics['protocol_log']}`",
                    f"- Process log: `{simulator_diagnostics['process_log']}`",
                    "",
                ]
            )
        if summary["errors"]:
            lines.extend(["## Errors", ""])
            lines.extend(f"- {error}" for error in summary["errors"])
            lines.append("")
        if self.case == "simulator-stable":
            cpu_stability = summary["cpu_stability"]
            lines.extend(
                [
                    "## CPU stability gate",
                    "",
                    f"- Racks stable / checked: "
                    f"`{cpu_stability['rack_count_stable']}/"
                    f"{cpu_stability['rack_count_checked']}`",
                    f"- Observation window: `{cpu_stability['window_seconds']} s`",
                    f"- Maximum adjacent-window mean change: "
                    f"`{cpu_stability['max_range_percent']}%`",
                    f"- Mean wait after W2002: `{cpu_stability['mean_wait_ms']} ms`",
                    f"- Maximum wait after W2002: `{cpu_stability['max_wait_ms']} ms`",
                    f"- Mean CPU in accepted windows: "
                    f"`{cpu_stability['mean_window_cpu_percent']}%`",
                    f"- Maximum adjacent-window CPU change observed: "
                    f"`{cpu_stability['maximum_window_delta_percent']} percentage points`",
                    "",
                ]
            )
        lines.extend(
            [
                "## Effective configuration",
                "",
                "```json",
                json.dumps(summary["configuration"], ensure_ascii=False, indent=2),
                "```",
                "",
                "## Host resource summary",
                "",
                "```json",
                json.dumps(summary["host"], ensure_ascii=False, indent=2),
                "```",
                "",
                "## Evidence",
                "",
                "- `summary.json`",
                "- `samples.csv`",
                "- `ccs_frames.jsonl`",
                "- `host_metrics.csv`",
                "- `external_mpd_events.jsonl`",
                "- `battery_mode_events.jsonl`",
                "- `battery_cycles.csv`",
                "- `ccms_process.log`",
                "",
            ]
        )
        if self.MPD is not None:
            lines[-1:-1] = [
                "- `MPD_process.log`",
                "- `MPD_protocol.log`",
            ]
        (self.evidence_dir / "report.md").write_text(
            "\n".join(lines),
            encoding="utf-8",
        )

    def _write_outputs(self) -> dict[str, Any]:
        self.run_end = utc_now()
        host_summary = self._write_host_metrics()
        summary = self._build_summary(host_summary)
        self._write_samples()
        self._write_frames()
        with (self.evidence_dir / "external_mpd_events.jsonl").open(
            "w", encoding="utf-8"
        ) as handle:
            for event in self.watcher.snapshot():
                handle.write(json.dumps(event, ensure_ascii=False) + "\n")
        with (self.evidence_dir / "battery_mode_events.jsonl").open(
            "w", encoding="utf-8"
        ) as handle:
            for event in self.remote_battery_events:
                handle.write(json.dumps(event, ensure_ascii=False) + "\n")
        cycle_fields = sorted(
            {key for cycle in self.battery_mode_cycles for key in cycle}
        ) or ["cycle_number", "success", "elapsed_ms", "error"]
        with (self.evidence_dir / "battery_cycles.csv").open(
            "w", newline="", encoding="utf-8"
        ) as handle:
            writer = csv.DictWriter(handle, fieldnames=cycle_fields)
            writer.writeheader()
            writer.writerows(self.battery_mode_cycles)
        (self.evidence_dir / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        self._write_report(summary)
        return summary

    def run(self) -> int:
        summary: dict[str, Any] | None = None
        try:
            self._preflight()
            self._start_services()
            if self.is_real:
                self._run_real_mpd()
            else:
                self._run_simulator_startup()
                self._wait_for_simulator_configuration()
                if self.case == "simulator-stable":
                    self._run_steady_workload()
        except Exception as exc:
            self.errors.append(f"runner: {type(exc).__name__}: {exc}")
            print(f"[ERROR] {type(exc).__name__}: {exc}", flush=True)
        finally:
            if self.MPD is not None:
                self.MPD.stop()
            if self.monitor is not None and self.monitor_started:
                self.monitor.stop()
            self.channel.close()
            if self.watcher_started:
                self.watcher.stop()
            if self.ccms is not None:
                self.ccms.stop()
            summary = self._write_outputs()
            print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)

        if summary["status"] == "PASS":
            return 0
        if summary["status"] == "WAITING_FOR_EXTERNAL_MPD":
            return 3
        return 2


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the three CCMS 84-rack / Rack-21 external MPD profiles"
    )
    parser.add_argument("--case", choices=CASE_CHOICES, required=True)
    parser.add_argument(
        "--mapping",
        default=str(CORE_ROOT / "db" / "ServerMap.csv"),
    )
    parser.add_argument("--ccs-host", default="127.0.0.1")
    parser.add_argument("--ccs-port", type=int, default=12345)
    parser.add_argument(
        "--mpd-host",
        default="127.0.0.1",
        help="CCMS IP used by FlowControl to reach simulators or physical MPDs",
    )
    parser.add_argument(
        "--remote-mode-uri",
        default=(
            os.getenv("REMOTE_MODE_URI")
            or "PYRO:battery_mode_api@192.168.127.99:8888"
        ),
        help="RemoteBatteryModeAPI URI (defaults to XMLServer's setting)",
    )
    parser.add_argument(
        "--remote-mode-profile",
        default=os.getenv("REMOTE_MODE_PROFILE", "P1"),
        help="RemoteBatteryModeAPI profile (P1 or P2)",
    )
    parser.add_argument("--remote-mode-timeout-seconds", type=float, default=30.0)
    parser.add_argument("--battery-entry-settle-seconds", type=float, default=20.0)
    parser.add_argument(
        "--battery-mode-cycle-count",
        type=int,
        default=100,
        help="Number of Battery Entry/Exit cycles for real-mpd-rack21",
    )
    parser.add_argument("--start-ccms", action="store_true")
    parser.add_argument("--ccms-pid", type=int, default=0)
    parser.add_argument("--ccms-script", default=str(CORE_ROOT / "main" / "ccms.py"))
    parser.add_argument("--ccs-ready-timeout-seconds", type=float, default=60.0)
    parser.add_argument("--command-timeout-seconds", type=float, default=120.0)
    parser.add_argument("--device-ready-timeout-seconds", type=float, default=180.0)
    parser.add_argument("--external-ready-wait-seconds", type=float, default=180.0)
    parser.add_argument("--measurement-rate-hz", type=float, default=1.0)
    parser.add_argument("--meas-write-interval", type=float, default=1.0)
    parser.add_argument(
        "--startup-concurrency",
        type=int,
        default=1,
        help="Only used by simulator-extreme; 1 reproduces serialized ramp-up, 84 is a burst",
    )
    parser.add_argument(
        "--stable-inter-request-delay-seconds",
        type=float,
        default=2.0,
    )
    parser.add_argument("--stable-cpu-window-seconds", type=float, default=5.0)
    parser.add_argument(
        "--stable-cpu-max-range-percent", type=float, default=10.0
    )
    parser.add_argument("--stable-cpu-timeout-seconds", type=float, default=45.0)
    parser.add_argument("--stable-warmup-seconds", type=float, default=60.0)
    parser.add_argument("--steady-duration-seconds", type=float, default=60.0)
    parser.add_argument("--steady-query-interval-seconds", type=float, default=5.0)
    parser.add_argument(
        "--output-dir",
        default=str(REPO_ROOT / "artifacts" / "performance_profiles"),
    )
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--influx-url", default="")
    parser.add_argument("--influx-org", default="")
    parser.add_argument("--influx-bucket", default="")
    parser.add_argument("--influx-token-file", default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    args.remote_mode_profile = args.remote_mode_profile.strip().upper()

    if args.start_ccms and args.ccms_pid:
        raise SystemExit("Use either --start-ccms or --ccms-pid, not both")
    if args.startup_concurrency <= 0:
        raise SystemExit("--startup-concurrency must be positive")
    if args.stable_inter_request_delay_seconds < 0:
        raise SystemExit("--stable-inter-request-delay-seconds must not be negative")
    if args.stable_cpu_window_seconds <= 0:
        raise SystemExit("--stable-cpu-window-seconds must be positive")
    if args.stable_cpu_max_range_percent <= 0:
        raise SystemExit("--stable-cpu-max-range-percent must be positive")
    if args.stable_cpu_timeout_seconds < args.stable_cpu_window_seconds:
        raise SystemExit(
            "--stable-cpu-timeout-seconds must be at least the CPU window"
        )
    if args.stable_warmup_seconds < 0 or args.steady_duration_seconds < 0:
        raise SystemExit("stable and steady durations must not be negative")
    if args.steady_query_interval_seconds <= 0:
        raise SystemExit("--steady-query-interval-seconds must be positive")
    if args.remote_mode_profile not in {"P1", "P2"}:
        raise SystemExit("--remote-mode-profile must be P1 or P2")
    if args.remote_mode_timeout_seconds <= 0:
        raise SystemExit("--remote-mode-timeout-seconds must be positive")
    if args.battery_entry_settle_seconds < 0:
        raise SystemExit("--battery-entry-settle-seconds must not be negative")
    if args.case == "real-mpd-rack21" and args.battery_mode_cycle_count <= 0:
        raise SystemExit("--battery-mode-cycle-count must be positive")
    if args.case != "real-mpd-rack21":
        args.battery_mode_cycle_count = 0
    if args.case == "real-mpd-rack21" and args.startup_concurrency != 1:
        raise SystemExit("--startup-concurrency is not used by real-mpd-rack21")
    if (
        args.case == "real-mpd-rack21"
        and not args.dry_run
        and args.mpd_host.strip().lower() in {"127.0.0.1", "localhost"}
    ):
        raise SystemExit(
            "--mpd-host must be a non-loopback CCMS address reachable by the "
            "physical MPDs"
        )
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    mapping = MappingModel(Path(args.mapping).resolve())
    if args.dry_run:
        if args.case == "real-mpd-rack21":
            devices = mapping.devices_for(21)
            print(
                json.dumps(
                    {
                        "case": args.case,
                        "rack_count": 1,
                        "task_count": 2,
                        "mpd_host": args.mpd_host,
                        "remote_mode_profile": args.remote_mode_profile,
                        "battery_entry_settle_seconds": (
                            args.battery_entry_settle_seconds
                        ),
                        "devices": [
                            {
                                "serialboard_id": device.serialboard_id,
                                "protectboard_id": device.protectboard_id,
                                "port": device.port,
                            }
                            for device in devices
                        ],
                        "starts_MPD": False,
                        "starts_remote_battery_api": False,
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
        else:
            print(
                json.dumps(
                    {
                        "case": args.case,
                        "rack_count": 84,
                        "task_count": 168,
                        "startup_concurrency": args.startup_concurrency,
                        "stable_delay_seconds": args.stable_inter_request_delay_seconds,
                        "stable_cpu_window_seconds": args.stable_cpu_window_seconds,
                        "stable_cpu_max_range_percent": args.stable_cpu_max_range_percent,
                        "stable_cpu_timeout_seconds": args.stable_cpu_timeout_seconds,
                        "starts_MPD_script": True,
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
        return 0
    return ProfileRunner(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
