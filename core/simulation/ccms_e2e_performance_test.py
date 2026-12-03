r"""Run a real CCMS end-to-end performance test.

This runner is an external CCS/MPD peer.  It does not write measurement data
directly to InfluxDB.  It starts (or connects to) the real CCMS process,
accepts the CCMS XML socket connection, sends real W2002/W2003/W2004/W2005
XML requests, and provides framed JSON MPD endpoints for the FlowControl
processes created by TaskManager.

The production CCMS therefore owns Task creation, Redis exchange, FlowControl,
MPD protocol handling, SQL writes, and InfluxDB writes.  InfluxDB is queried
only after the run for data-completeness and heartbeat verification.

Typical formal execution (from the repository root):

    $env:CCMS_INFLUXDB_TOKEN = "<test-token>"
    .\.venv\Scripts\python.exe .\core\simulation\ccms_e2e_performance_test.py `
        --start-ccms --profile baseline --duration-seconds 1800 `
        --warmup-seconds 600 --measurement-rate-hz 1 `
        --meas-write-interval 1 --output-dir artifacts\performance

For full scale, use ``--profile full-scale``.  The external SQL Server,
Redis, and InfluxDB services must already be initialized.  The default CCMS
configuration connects to the CCS peer on 127.0.0.1:12345.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import queue
import socket
import statistics
import struct
import subprocess
import sys
import threading
import time
import traceback
import uuid
import xml.etree.ElementTree as ET  # noqa: S314
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterable


REPO_ROOT = Path(__file__).resolve().parents[2]
CORE_ROOT = REPO_ROOT / "core"
SIMULATION_ROOT = CORE_ROOT / "simulation"
for import_path in (str(CORE_ROOT), str(SIMULATION_ROOT)):
    if import_path not in sys.path:
        sys.path.insert(0, import_path)

try:
    import pandas as pd
    import psutil
    from influxdb_client import InfluxDBClient
    from XMLServer import XMLSocketServer
    from balps.influxdb_mgr import DEFAULT_INFLUXDB_TOKEN
except ImportError as exc:  # pragma: no cover - environment diagnostic
    raise SystemExit(
        "The real E2E runner requires the project virtual environment: "
        f"{exc}"
    ) from exc


UTC = timezone.utc
FRAME_HEADER = struct.Struct(">I")
CELL_COUNT_PER_SERIAL_BOARD = 6
DEFAULT_CCS_HOST = "127.0.0.1"
DEFAULT_CCS_PORT = 12345
DEFAULT_INFLUX_URL = os.getenv("CCMS_INFLUXDB_URL", "http://localhost:8086")
DEFAULT_INFLUX_ORG = os.getenv("CCMS_INFLUXDB_ORG", "delta")
DEFAULT_INFLUX_BUCKET = os.getenv("CCMS_INFLUXDB_BUCKET", "StoreHouseMeasData")
FULL_SCALE_TEST_ITEMS = [
    {
        "test_id": "PT-84-SUSTAINED-001",
        "test_name": "84-Racks 持續量測寫入測試",
        "purpose": "168 Tasks、1,008 Cells，以每 Cell 每秒一筆為目標，核對送出與 InfluxDB 寫入量。",
    },
    {
        "test_id": "PT-84-MIXED-001",
        "test_name": "84-Racks 同時混合負載測試",
        "purpose": "逐 Rack 啟動時讓後續 W2002 與既有 Rack 的量測寫入重疊，再於 84 Rack 持續寫入期間混合執行 W2003、W1001 與 W2004。",
    },
]


def utc_now() -> datetime:
    return datetime.now(UTC)


def iso_time(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def percentile(values: Iterable[float], q: float) -> float | None:
    ordered = sorted(float(value) for value in values)
    if not ordered:
        return None
    if len(ordered) == 1:
        return round(ordered[0], 6)
    position = (len(ordered) - 1) * q
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    result = ordered[lower] + (ordered[upper] - ordered[lower]) * fraction
    return round(result, 6)


def recv_exact(sock: socket.socket, count: int) -> bytes:
    chunks: list[bytes] = []
    remaining = count
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("peer closed the socket")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_frame(sock: socket.socket) -> bytes:
    header = recv_exact(sock, FRAME_HEADER.size)
    length = FRAME_HEADER.unpack(header)[0]
    if length <= 0 or length > 64 * 1024 * 1024:
        raise ValueError(f"invalid frame length: {length}")
    return recv_exact(sock, length)


def send_frame(sock: socket.socket, payload: bytes) -> None:
    sock.sendall(FRAME_HEADER.pack(len(payload)) + payload)


class FrameReader:
    """Read length-prefixed frames without losing a partial TCP read."""

    def __init__(self, sock: socket.socket):
        self.sock = sock
        self.buffer = bytearray()

    def read(self) -> bytes:
        while len(self.buffer) < FRAME_HEADER.size:
            chunk = self.sock.recv(64 * 1024)
            if not chunk:
                raise ConnectionError("peer closed the socket")
            self.buffer.extend(chunk)

        length = FRAME_HEADER.unpack(self.buffer[: FRAME_HEADER.size])[0]
        if length <= 0 or length > 64 * 1024 * 1024:
            raise ValueError(f"invalid frame length: {length}")
        frame_size = FRAME_HEADER.size + length
        while len(self.buffer) < frame_size:
            chunk = self.sock.recv(64 * 1024)
            if not chunk:
                raise ConnectionError("peer closed the socket")
            self.buffer.extend(chunk)
        payload = bytes(self.buffer[FRAME_HEADER.size : frame_size])
        del self.buffer[:frame_size]
        return payload


def xml_meta(payload: bytes) -> tuple[str, str, str, str]:
    root = ET.fromstring(payload)  # noqa: S314
    return (
        root.findtext("./HEADER/MESSAGENAME") or "",
        root.findtext("./HEADER/TRANSACTIONID") or "",
        root.findtext("./BODY/TRX_ID") or "",
        root.findtext("./RETURN/RETURNCODE") or "",
    )


@dataclass(frozen=True)
class RackDevice:
    storehouse_id: int
    pallet_position: str
    serialboard_id: str
    protectboard_id: str
    port: int


class MappingModel:
    """Load the same mapping shape used by the production XML builders."""

    def __init__(self, path: Path):
        self.path = path
        self.frame = pd.read_csv(path, encoding="utf-8-sig")
        required = {
            "StoreHouseID",
            "PalletID",
            "SerialBoardID",
            "ProtectBoardID",
            "PalletPosition",
            "Position",
            "QRCODEID",
        }
        missing = required.difference(self.frame.columns)
        if missing:
            raise ValueError(f"mapping is missing columns: {sorted(missing)}")
        self.frame["StoreHouseID"] = self.frame["StoreHouseID"].astype(int)
        self.frame["Position"] = self.frame["Position"].astype(int)
        self.frame["PalletPosition"] = self.frame["PalletPosition"].astype(str).str.upper()
        self.storehouses = sorted(int(value) for value in self.frame["StoreHouseID"].unique())
        self._devices: dict[int, tuple[RackDevice, ...]] = {}
        for storehouse_id in self.storehouses:
            rows = self.frame[self.frame["StoreHouseID"] == storehouse_id]
            devices: list[RackDevice] = []
            for pallet_position in ("L", "R"):
                pallet = rows[rows["PalletPosition"] == pallet_position]
                if pallet.empty:
                    raise ValueError(
                        f"StoreHouse [R{storehouse_id}] has no {pallet_position} pallet"
                    )
                serialboard_id = str(pallet.iloc[0]["SerialBoardID"])
                protectboard_id = str(pallet.iloc[0]["ProtectBoardID"])
                suffix = protectboard_id[4:7]
                if not suffix.isdigit():
                    raise ValueError(
                        f"ProtectBoardID does not contain a numeric port suffix: {protectboard_id}"
                    )
                devices.append(
                    RackDevice(
                        storehouse_id=storehouse_id,
                        pallet_position=pallet_position,
                        serialboard_id=serialboard_id,
                        protectboard_id=protectboard_id,
                        port=20000 + int(suffix),
                    )
                )
            self._devices[storehouse_id] = tuple(devices)

    def devices_for(self, storehouse_id: int) -> tuple[RackDevice, ...]:
        return self._devices[storehouse_id]

    def all_devices(self, storehouses: Iterable[int]) -> list[RackDevice]:
        return [
            device
            for storehouse_id in storehouses
            for device in self.devices_for(storehouse_id)
        ]

    def xml_builder(self) -> XMLSocketServer:
        # The request builders only require the CCSMap-shaped DataFrame.  Do
        # not instantiate XMLSocketServer here: its constructor opens real DB
        # connections and binds the production CCS port.
        builder = object.__new__(XMLSocketServer)
        builder.meas_map = self.frame
        return builder


@dataclass
class ReceivedXml:
    sequence: int
    monotonic_ns: int
    wall_time: str
    message_name: str
    transaction_id: str
    trx_id: str
    return_code: str
    payload: bytes
    consumed: bool = False


class CCSChannel:
    """CCS-side TCP peer used by the real CCMS message_api."""

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind((host, port))
        self.listener.listen(1)
        self.listener.settimeout(0.5)
        self.connection: socket.socket | None = None
        self.connected = threading.Event()
        self.stop_event = threading.Event()
        self.condition = threading.Condition()
        self.send_lock = threading.Lock()
        self.frames: list[ReceivedXml] = []
        self.errors: list[str] = []
        self.accept_thread = threading.Thread(
            target=self._accept_loop, name="ccs-peer-accept", daemon=True
        )
        self.reader_thread: threading.Thread | None = None

    def start(self) -> None:
        self.accept_thread.start()

    def _accept_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                connection, _address = self.listener.accept()
            except socket.timeout:
                continue
            except OSError as exc:
                if not self.stop_event.is_set():
                    self.errors.append(f"CCS accept failed: {exc}")
                return
            if self.connection is not None:
                connection.close()
                continue
            # Keep the accepted socket blocking.  A timeout in the middle of
            # a length-prefixed XML frame would discard the partial frame and
            # desynchronise every subsequent response.  ``close()`` shuts the
            # socket down and wakes this reader when the run ends.
            connection.settimeout(None)
            self.connection = connection
            self.connected.set()
            self.reader_thread = threading.Thread(
                target=self._reader_loop, name="ccs-peer-reader", daemon=True
            )
            self.reader_thread.start()
            return

    def _reader_loop(self) -> None:
        assert self.connection is not None
        while not self.stop_event.is_set():
            try:
                payload = recv_frame(self.connection)
            except (ConnectionError, OSError, ValueError) as exc:
                if not self.stop_event.is_set():
                    self.errors.append(f"CCS receive failed: {exc}")
                with self.condition:
                    self.condition.notify_all()
                return
            try:
                name, transaction_id, trx_id, return_code = xml_meta(payload)
            except ET.ParseError as exc:
                self.errors.append(f"invalid XML from CCMS: {exc}")
                continue
            frame = ReceivedXml(
                sequence=len(self.frames),
                monotonic_ns=time.perf_counter_ns(),
                wall_time=iso_time(utc_now()),
                message_name=name,
                transaction_id=transaction_id,
                trx_id=trx_id,
                return_code=return_code,
                payload=payload,
            )
            with self.condition:
                self.frames.append(frame)
                self.condition.notify_all()

    def wait_connected(
        self,
        timeout: float,
        progress_callback: Callable[[str], None] | None = None,
    ) -> None:
        deadline = time.monotonic() + timeout
        next_report = time.monotonic()
        while not self.connected.is_set():
            now = time.monotonic()
            remaining = deadline - now
            if remaining <= 0:
                details = "; ".join(self.errors[-3:])
                raise TimeoutError(
                    f"CCMS did not connect to CCS {self.host}:{self.port}"
                    + (f" ({details})" if details else "")
                )
            if progress_callback is not None and now >= next_report:
                progress_callback(
                    f"still waiting for CCMS CCS connection; "
                    f"remaining={remaining:.1f}s errors={self.errors[-3:]}"
                )
                next_report = now + 5.0
            self.connected.wait(min(1.0, remaining))

    def send(self, payload: bytes) -> int:
        connection = self.connection
        if connection is None or not self.connected.is_set():
            raise ConnectionError("CCMS CCS connection is not ready")
        # Capture the frame boundary before sending.  A fast CCMS reply can
        # arrive before sendall() returns; taking len(frames) afterwards
        # would make that valid reply invisible to wait_for().
        with self.condition:
            after_sequence = len(self.frames)
        with self.send_lock:
            send_frame(connection, payload)
        return after_sequence

    def wait_for(
        self,
        names: set[str],
        after_sequence: int,
        timeout: float,
        transaction_id: str | None = None,
        progress_callback: Callable[[str], None] | None = None,
    ) -> ReceivedXml:
        deadline = time.monotonic() + timeout
        next_report = time.monotonic() + 5.0
        with self.condition:
            while True:
                for frame in self.frames[after_sequence:]:
                    if frame.consumed or frame.message_name not in names:
                        continue
                    if transaction_id and frame.transaction_id != transaction_id:
                        continue
                    frame.consumed = True
                    return frame
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    recent = [frame.message_name for frame in self.frames[-12:]]
                    raise TimeoutError(
                        f"timeout waiting for {sorted(names)}; recent={recent}"
                    )
                now = time.monotonic()
                if progress_callback is not None and now >= next_report:
                    recent = [frame.message_name for frame in self.frames[-12:]]
                    progress_callback(
                        f"still waiting for reply={sorted(names)}; "
                        f"remaining={remaining:.1f}s frames={len(self.frames)} "
                        f"recent={recent} errors={self.errors[-3:]}"
                    )
                    next_report = now + 5.0
                self.condition.wait(min(0.2, remaining))

    def close(self) -> None:
        self.stop_event.set()
        for sock in (self.connection, self.listener):
            if sock is not None:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    sock.close()
                except OSError:
                    pass
        with self.condition:
            self.condition.notify_all()
        if self.reader_thread is not None:
            self.reader_thread.join(timeout=2)
        if self.accept_thread.ident is not None:
            self.accept_thread.join(timeout=2)


class MPDSimulator:
    """Protocol-faithful framed JSON MPD/MPD endpoint for one Task."""

    def __init__(
        self,
        device: RackDevice,
        measurement_rate_hz: float,
        host: str = DEFAULT_CCS_HOST,
    ):
        self.device = device
        # Expose the FlowControl listener port for preflight conflict checks.
        self.port = device.port
        self.measurement_rate_hz = measurement_rate_hz
        self.host = host
        self.stop_event = threading.Event()
        self.configured = threading.Event()
        self.alarm_queue: queue.Queue[int] = queue.Queue()
        self.ready = threading.Event()
        self.send_lock = threading.Lock()
        self.sock: socket.socket | None = None
        self.thread = threading.Thread(
            target=self._run, name=f"esp-{device.serialboard_id}", daemon=True
        )
        self.errors: list[str] = []
        self.error_count = 0
        self.data_frames_sent = 0
        self.cell_samples_sent = 0
        self.heartbeat_samples_ms: list[float] = []
        self.alarm_frames_sent = 0

    def _record_error(self, message: str) -> None:
        self.error_count += 1
        if len(self.errors) < 10:
            self.errors.append(message)

    def start(self) -> None:
        self.thread.start()

    def _run(self) -> None:
        while not self.stop_event.is_set():
            try:
                self.sock = socket.create_connection(
                    (self.host, self.device.port), timeout=0.5
                )
                self.sock.settimeout(0.05)
                self.ready.set()
                self._serve()
            except (ConnectionRefusedError, TimeoutError, socket.timeout):
                if not self.stop_event.is_set():
                    time.sleep(0.1)
            except OSError as exc:
                if not self.stop_event.is_set():
                    self._record_error(f"{type(exc).__name__}: {exc}")
                    time.sleep(0.1)
            except Exception as exc:  # pragma: no cover - runtime diagnostic
                self._record_error(f"{type(exc).__name__}: {exc}")
                time.sleep(0.1)
            finally:
                self.configured.clear()
                self.ready.clear()
                if self.sock is not None:
                    try:
                        self.sock.close()
                    except OSError:
                        pass
                    self.sock = None

    def _send(self, value: dict) -> None:
        if self.sock is None:
            return
        payload = json.dumps(value, separators=(",", ":")).encode("utf-8")
        with self.send_lock:
            send_frame(self.sock, payload)

    def _serve(self) -> None:
        interval = 1.0 / self.measurement_rate_hz
        # Match MPD.py: normal DATA starts after one measurement interval
        # from connection, rather than immediately after Config is ACKed.
        next_data = time.monotonic() + interval
        reader = FrameReader(self.sock)
        while not self.stop_event.is_set() and self.sock is not None:
            now = time.monotonic()
            if self.configured.is_set() and now >= next_data:
                self._send(self._data_payload())
                self.data_frames_sent += 1
                self.cell_samples_sent += CELL_COUNT_PER_SERIAL_BOARD
                next_data = now + interval

            if self.configured.is_set():
                try:
                    alarm_code = self.alarm_queue.get_nowait()
                except queue.Empty:
                    alarm_code = None
                if alarm_code is not None:
                    self._send(self._alarm_payload(alarm_code))
                    self.alarm_frames_sent += 1

            try:
                payload = reader.read()
            except socket.timeout:
                continue
            except (ConnectionError, OSError) as exc:
                if not self.stop_event.is_set():
                    self._record_error(f"{type(exc).__name__}: {exc}")
                return

            try:
                request = json.loads(payload.decode("utf-8"))
                message = request.get("Msg", {}).get("0", "")
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                self._record_error(f"invalid MPD request: {exc}")
                continue

            if message == "Config":
                self._send(self._ack_payload(request))
                self.configured.set()
            elif message == "Check":
                self._send(self._ack_payload(request))
                self.configured.set()
            elif message == "HeartbeatRequest":
                started = time.perf_counter_ns()
                self._send({"Msg": {"0": "HeartbeatAck"}, "Tid": request.get("Tid", {"0": ""})})
                self.heartbeat_samples_ms.append(
                    (time.perf_counter_ns() - started) / 1_000_000
                )
            # Polling is the response envelope sent by CCMS after DATA.  The
            # simulator continues its one-Hz DATA schedule independently.

    def _identity(self) -> dict:
        return {
            "SerialBoardID": {"0": self.device.serialboard_id},
            "ProtectBoardID": {"0": self.device.protectboard_id},
        }

    @staticmethod
    def _device_timers() -> dict[str, dict[str, int]]:
        timer = time.time()
        seconds = round(timer - 0.5)
        milliseconds = int((round(timer, 3) - seconds) * 1000)
        return {
            "TimerT1s": {"0": seconds},
            "TimerT1ms": {"0": milliseconds},
        }

    @staticmethod
    def _positions() -> dict[str, int]:
        return {
            str(index): index + 1
            for index in range(CELL_COUNT_PER_SERIAL_BOARD)
        }

    def _ack_payload(self, request: dict) -> dict:
        message = request.get("Msg", {}).get("0", "")
        try:
            step = int(request.get("Step", {}).get("0", 0))
        except (TypeError, ValueError):
            step = 0
        position = 0 if message == "Config" or step == 3 else 1
        return {
            "Msg": {"0": "ACK"},
            "ReturnCode": {"0": 0},
            **self._identity(),
            **self._device_timers(),
            "Status": {"0": 134184960},
            "Position": {"0": position},
            "RSSI": {"0": 0},
            "WarCnt": {"0": 0},
        }

    def _data_payload(self) -> dict:
        return {
            "Msg": {"0": "Data"},
            "ReturnCode": {"0": 0},
            **self._identity(),
            **self._device_timers(),
            "Status": {"0": 134184960},
            "Step": {"0": 0},
            "Volt": {str(index): 3117 for index in range(CELL_COUNT_PER_SERIAL_BOARD)},
            "Temp": {str(index): 231 for index in range(CELL_COUNT_PER_SERIAL_BOARD)},
            "Curr": {"0": 17200},
            "WireVolt": {str(index): 200 for index in range(5)},
            "FETState": {"0": 1},
            "Fuse": {"0": 0},
            "AFE": {"0": "0x12"},
            "WifiSTDisConn": {"0": 0},
            "WifiLTDisConn": {"0": 0},
            "SocketSTDisConn": {"0": 0},
            "SocketLTDisConn": {"0": 0},
            "HeartbeatTxCount": {"0": 10},
            "HeartbeatLossCount": {"0": 0},
            "HeartbeatLastRttMs": {"0": 32},
            "HeartbeatRttMaxMs": {"0": 40},
            "HeatbeatTimeoutFlag": {"0": 0},
            "WifiReconnLastMs": {"0": 0},
            "WifiReconnAvgMs": {"0": 0},
            "WifiReconnMaxMs": {"0": 0},
            "WifiReconnTimes": {"0": 0},
            "SocketReconnLastMs": {"0": 0},
            "SocketReconnAvgMs": {"0": 0},
            "SocketReconnMaxMs": {"0": 0},
            "SocketReconnTimes": {"0": 0},
            "RSSI": {"0": 0},
            "WarCnt": {"0": 0},
        }

    def _alarm_payload(self, alarm_code: int) -> dict:
        return {
            "Msg": {"0": "ALARM"},
            "ReturnCode": {"0": alarm_code},
            "Status": {"0": alarm_code},
            "TimerT1s": {"0": int(time.time())},
            "TimerT1ms": {"0": 0},
            "ErrorCode": {str(index): "OT" for index in range(CELL_COUNT_PER_SERIAL_BOARD)},
            "ErrorValue": {str(index): "450" for index in range(CELL_COUNT_PER_SERIAL_BOARD)},
            "Volt": {str(index): 4000 for index in range(CELL_COUNT_PER_SERIAL_BOARD)},
            "Temp": {str(index): 450 for index in range(CELL_COUNT_PER_SERIAL_BOARD)},
            "Curr": {"0": 1000},
            "WireVolt": {str(index): 100 for index in range(5)},
            "FETState": {"0": 1},
            "Fuse": {"0": 0},
            "AFE": {"0": "0x12"},
            "Step": {"0": 0},
            **self._identity(),
            "Position": self._positions(),
        }

    def trigger_alarm(self, alarm_code: int = 2) -> None:
        self.alarm_queue.put(alarm_code)

    def stop(self) -> None:
        self.stop_event.set()
        if self.sock is not None:
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass
        if self.thread.ident is not None:
            self.thread.join(timeout=3)


@dataclass
class OperationSample:
    operation: str
    phase: str
    storehouse_id: int | str
    transaction_id: str
    start_wall_time: str
    end_wall_time: str
    latency_ms: float | None
    success: bool
    reply_name: str = ""
    return_code: str = ""
    error: str = ""


class HostResourceMonitor:
    def __init__(self, root_pid: int | None, interval: float = 1.0):
        self.root_pid = root_pid or os.getpid()
        self.interval = interval
        self.stop_event = threading.Event()
        self.samples: list[dict] = []
        self._cpu_times_by_pid: dict[int, tuple[float, float]] = {}
        self.thread = threading.Thread(
            target=self._run, name="performance-host-monitor", daemon=True
        )

    def start(self) -> None:
        self.thread.start()

    def _run(self) -> None:
        try:
            root = psutil.Process(self.root_pid)
        except psutil.Error:
            root = None
        while not self.stop_event.is_set():
            processes = []
            if root is not None:
                try:
                    processes = [root] + root.children(recursive=True)
                except psutil.Error:
                    processes = []
            cpu = 0.0
            rss = 0
            alive = 0
            current_pids = set()
            sample_time = time.monotonic()
            for process in processes:
                try:
                    pid = process.pid
                    current_pids.add(pid)
                    cpu_times = process.cpu_times()
                    cpu_time = cpu_times.user + cpu_times.system
                    previous = self._cpu_times_by_pid.get(pid)
                    if previous is not None:
                        elapsed = sample_time - previous[1]
                        if elapsed > 0:
                            cpu += max(0.0, cpu_time - previous[0]) / elapsed * 100
                    self._cpu_times_by_pid[pid] = (cpu_time, sample_time)
                    rss += process.memory_info().rss
                    alive += 1
                except psutil.Error:
                    continue
            self._cpu_times_by_pid = {
                pid: sample
                for pid, sample in self._cpu_times_by_pid.items()
                if pid in current_pids
            }
            self.samples.append(
                {
                    "wall_time": iso_time(utc_now()),
                    "process_cpu_percent": round(cpu, 3),
                    "process_rss_bytes": rss,
                    "process_count": alive,
                    "host_cpu_percent": psutil.cpu_percent(interval=None),
                    "host_memory_percent": psutil.virtual_memory().percent,
                }
            )
            self.stop_event.wait(self.interval)

    def stop(self) -> None:
        self.stop_event.set()
        self.thread.join(timeout=3)

    def summary(self) -> dict:
        if not self.samples:
            return {}
        cpu = [float(row["process_cpu_percent"]) for row in self.samples]
        rss = [int(row["process_rss_bytes"]) for row in self.samples]
        process_counts = [int(row["process_count"]) for row in self.samples]
        return {
            "sample_count": len(self.samples),
            "sample_interval_seconds": self.interval,
            "process_cpu_peak_percent": round(max(cpu), 3),
            "process_cpu_mean_percent": round(statistics.mean(cpu), 3),
            "process_rss_peak_bytes": max(rss),
            "process_rss_peak_gb": round(max(rss) / (1024**3), 3),
            "process_count_peak": max(process_counts),
            "host_cpu_peak_percent": round(
                max(float(row["host_cpu_percent"]) for row in self.samples), 3
            ),
            "host_memory_peak_percent": round(
                max(float(row["host_memory_percent"]) for row in self.samples), 3
            ),
        }


class InfluxVerifier:
    """Read-only verifier for data written by the real CCMS process."""

    def __init__(self, args: argparse.Namespace):
        # Use the same fallback as the production CCMS InfluxDB manager.  An
        # explicit environment variable or token file still overrides it.
        token = (
            os.getenv("CCMS_INFLUXDB_TOKEN")
            or os.getenv("INFLUXDB_TOKEN")
            or DEFAULT_INFLUXDB_TOKEN
        )
        token_file = Path(args.influx_token_file) if args.influx_token_file else None
        if token_file:
            token = token_file.read_text(encoding="utf-8-sig").strip()
        self.reason = ""
        self.client = None
        self.query_api = None
        self.url = args.influx_url
        self.org = args.influx_org
        self.bucket = args.influx_bucket
        if not token:
            self.reason = "CCMS_INFLUXDB_TOKEN/INFLUXDB_TOKEN is not configured"
            return
        try:
            self.client = InfluxDBClient(
                url=self.url,
                token=token,
                org=self.org,
                timeout=int(args.influx_timeout_seconds * 1000),
            )
            self.query_api = self.client.query_api()
        except Exception as exc:  # pragma: no cover - external service diagnostic
            self.reason = f"InfluxDB client initialization failed: {exc}"

    def _query_values(self, query: str) -> list[float]:
        if self.query_api is None:
            return []
        values: list[float] = []
        for record in self.query_api.query_stream(query=query, org=self.org):
            value = record.values.get("_value")
            if value is None:
                continue
            try:
                values.append(float(value))
            except (TypeError, ValueError):
                continue
        return values

    def _range(self, start: datetime, stop: datetime) -> str:
        return (
            f'from(bucket: {json.dumps(self.bucket)}) '
            f'|> range(start: time(v: {json.dumps(iso_time(start))}), '
            f'stop: time(v: {json.dumps(iso_time(stop))}))'
        )

    def count_measurement(
        self, measurement: str, field: str, start: datetime, stop: datetime
    ) -> int | None:
        query = (
            f'{self._range(start, stop)} '
            f'|> filter(fn: (r) => r._measurement == {json.dumps(measurement)} '
            f'and r._field == {json.dumps(field)}) '
            '|> count()'
        )
        values = self._query_values(query)
        return int(sum(values)) if values else 0

    def distinct_meas_cell_identities(
        self, start: datetime, stop: datetime
    ) -> list[tuple[str, str, str]]:
        query = (
            f'{self._range(start, stop)} '
            '|> filter(fn: (r) => r._measurement == "meas_data" '
            'and r._field == "voltage") '
            '|> group(columns: ["storehouse_id", "pallet_position", "position_id"]) '
            '|> first()'
        )
        if self.query_api is None:
            return []
        identities: set[tuple[str, str, str]] = set()
        for record in self.query_api.query_stream(query=query, org=self.org):
            values = record.values
            identity_values = (
                values.get("storehouse_id"),
                values.get("pallet_position"),
                values.get("position_id"),
            )
            if any(value is None for value in identity_values):
                continue
            identities.add(tuple(str(value) for value in identity_values))
        return sorted(identities)

    def quantile_measurement(
        self,
        measurement: str,
        start: datetime,
        stop: datetime,
        filters: str,
        q: float,
    ) -> float | None:
        query = (
            f'{self._range(start, stop)} '
            f'|> filter(fn: (r) => r._measurement == {json.dumps(measurement)} '
            f'and {filters}) '
            '|> group() '
            f'|> quantile(column: "_value", q: {q})'
        )
        values = self._query_values(query)
        return values[0] if values else None

    def verify(
        self,
        start: datetime,
        stop: datetime,
        heartbeat_start: datetime | None = None,
        heartbeat_stop: datetime | None = None,
    ) -> dict:
        if self.query_api is None:
            return {"status": "NOT_AVAILABLE", "reason": self.reason}
        result = {"status": "OK", "bucket": self.bucket, "errors": []}
        try:
            heartbeat_start = heartbeat_start or start
            heartbeat_stop = heartbeat_stop or stop
            result["meas_data_voltage_points"] = self.count_measurement(
                "meas_data", "voltage", start, stop
            )
            result["meas_data_cell_identities"] = self.distinct_meas_cell_identities(
                start, stop
            )
            perf_filter = (
                'r.item == "HeartbeatRspTime" and r._field == "data"'
            )
            result["heartbeat_p50_ms"] = self.quantile_measurement(
                "perf", heartbeat_start, heartbeat_stop, perf_filter, 0.50
            )
            result["heartbeat_p95_ms"] = self.quantile_measurement(
                "perf", heartbeat_start, heartbeat_stop, perf_filter, 0.95
            )
            result["heartbeat_p99_ms"] = self.quantile_measurement(
                "perf", heartbeat_start, heartbeat_stop, perf_filter, 0.99
            )
        except Exception as exc:  # pragma: no cover - external service diagnostic
            result["status"] = "ERROR"
            result["errors"].append(str(exc))
        return result

    def close(self) -> None:
        if self.client is not None:
            self.client.close()


class RealCCMSPerformanceRunner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.mapping = MappingModel(Path(args.mapping).resolve())
        rack_count = args.rack_count
        if rack_count is None:
            rack_count = 1 if args.profile == "baseline" else 84
        if rack_count <= 0 or rack_count > len(self.mapping.storehouses):
            raise ValueError(
                f"rack count must be between 1 and {len(self.mapping.storehouses)}"
            )
        self.storehouses = self.mapping.storehouses[:rack_count]
        self.devices = [
            MPDSimulator(
                device,
                args.measurement_rate_hz,
                host=args.mpd_host,
            )
            for device in self.mapping.all_devices(self.storehouses)
        ]
        self.builder = self.mapping.xml_builder()
        self.channel = CCSChannel(args.ccs_host, args.ccs_port)
        self.samples: list[OperationSample] = []
        self.ccms_process: subprocess.Popen | None = None
        self.ccms_log_handle = None
        self.monitor: HostResourceMonitor | None = None
        self.influx = InfluxVerifier(args)
        self.run_start_wall = utc_now()
        self.run_end_wall = self.run_start_wall
        self.generated_cells_at_run_start = 0
        self.measurement_window_start_wall: datetime | None = None
        self.measurement_window_end_wall: datetime | None = None
        self.measurement_window_start_frames: dict[str, int] = {}
        self.measurement_window_end_frames: dict[str, int] = {}
        self.w2002_startup_overlap_events: list[dict[str, Any]] = []
        self.errors: list[str] = []
        self.output_dir = Path(args.output_dir).resolve() / (
            args.run_id or utc_now().strftime("%Y%m%dT%H%M%SZ")
        )
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.command_lock = threading.Lock()
        self.outputs_written = False

    def _start_ccms(self) -> None:
        if not self.args.start_ccms:
            return
        env = os.environ.copy()
        env["CCMS_MEAS_WRITE_INTERVAL"] = str(self.args.meas_write_interval)
        env["CCMS_INFLUXDB_URL"] = self.args.influx_url
        env["CCMS_INFLUXDB_ORG"] = self.args.influx_org
        env["CCMS_INFLUXDB_BUCKET"] = self.args.influx_bucket
        env["CCMS_CCS_IP"] = self.args.ccs_host
        env["CCMS_CCS_PORT"] = str(self.args.ccs_port)
        env["CCMS_IP"] = self.args.mpd_host
        if self.args.influx_token_file:
            env["CCMS_INFLUXDB_TOKEN"] = Path(
                self.args.influx_token_file
            ).read_text(encoding="utf-8-sig").strip()
        log_path = self.output_dir / "ccms_process.log"
        self.ccms_log_handle = log_path.open("w", encoding="utf-8")
        script = Path(self.args.ccms_script).resolve()
        self.ccms_process = subprocess.Popen(
            [sys.executable, str(script)],
            cwd=str(REPO_ROOT),
            env=env,
            stdout=self.ccms_log_handle,
            stderr=subprocess.STDOUT,
        )

    def _preflight(self) -> None:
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
                    for token in process.info.get("cmdline") or []:
                        candidate = Path(token)
                        if not candidate.is_absolute():
                            candidate = cwd / candidate
                        try:
                            if candidate.resolve() == ccms_script:
                                conflicts.append(
                                    f"CCMS process PID {process.pid} is already running"
                                )
                                break
                        except (OSError, RuntimeError):
                            continue
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    continue

        required_ports = {device.port for device in self.devices}
        try:
            connections = psutil.net_connections(kind="tcp")
        except (psutil.AccessDenied, OSError) as exc:
            raise RuntimeError(
                "Cannot inspect FlowControl TCP listeners safely: "
                f"{exc}"
            ) from exc
        if self.args.start_ccms:
            ccs_listeners = sorted(
                {
                    connection.pid or 0
                    for connection in connections
                    if connection.status == psutil.CONN_LISTEN
                    and connection.laddr
                    and connection.laddr.port == self.args.ccs_port
                    and (connection.pid or 0) != os.getpid()
                }
            )
            if ccs_listeners:
                conflicts.append(
                    f"CCS port {self.args.ccs_port} is already listening "
                    "(use --ccms-pid to attach to that CCMS instance)"
                )
        allowed_flowcontrol_pids: set[int] = set()
        if self.args.ccms_pid:
            try:
                attached_ccms = psutil.Process(self.args.ccms_pid)
                allowed_flowcontrol_pids.add(attached_ccms.pid)
                allowed_flowcontrol_pids.update(
                    process.pid for process in attached_ccms.children(recursive=True)
                )
            except psutil.Error as exc:
                conflicts.append(
                    f"Cannot inspect attached CCMS PID {self.args.ccms_pid}: {exc}"
                )
        listeners = sorted(
            {
                (connection.laddr.port, connection.pid or 0)
                for connection in connections
                if connection.status == psutil.CONN_LISTEN
                and connection.laddr
                and connection.laddr.port in required_ports
                and (connection.pid or 0) not in allowed_flowcontrol_pids
            }
        )
        if listeners:
            conflicts.append(
                "FlowControl ports already listening: "
                + ", ".join(
                    f"{port} (PID {pid})" for port, pid in listeners[:12]
                )
            )
        if self.args.ccms_pid and not psutil.pid_exists(self.args.ccms_pid):
            conflicts.append(f"CCMS PID {self.args.ccms_pid} does not exist")

        if conflicts:
            raise RuntimeError(
                "Preflight failed before CCMS startup or database changes: "
                + "; ".join(conflicts)
            )

    def _send_command(
        self,
        operation: str,
        storehouse_id: int,
        payload: bytes,
        expected_reply: str,
        transaction_id: str,
        phase: str,
    ) -> ReceivedXml | None:
        with self.command_lock:
            start_wall = utc_now()
            start_ns = time.perf_counter_ns()
            after_sequence = self.channel.send(payload)
            try:
                frame = self.channel.wait_for(
                    {expected_reply},
                    after_sequence=after_sequence,
                    timeout=self.args.command_timeout_seconds,
                    transaction_id=transaction_id,
                )
                end_ns = frame.monotonic_ns
                sample = OperationSample(
                    operation=operation,
                    phase=phase,
                    storehouse_id=storehouse_id,
                    transaction_id=transaction_id,
                    start_wall_time=iso_time(start_wall),
                    end_wall_time=frame.wall_time,
                    latency_ms=round((end_ns - start_ns) / 1_000_000, 6),
                    success=frame.return_code in ("", "0"),
                    reply_name=frame.message_name,
                    return_code=frame.return_code,
                )
                self.samples.append(sample)
                if not sample.success:
                    self.errors.append(
                        f"{operation} StoreHouse [R{storehouse_id}]: "
                        f"ReturnCode={frame.return_code}"
                    )
                return frame
            except Exception as exc:
                end_wall = utc_now()
                sample = OperationSample(
                    operation=operation,
                    phase=phase,
                    storehouse_id=storehouse_id,
                    transaction_id=transaction_id,
                    start_wall_time=iso_time(start_wall),
                    end_wall_time=iso_time(end_wall),
                    latency_ms=round((time.perf_counter_ns() - start_ns) / 1_000_000, 6),
                    success=False,
                    reply_name="",
                    error=str(exc),
                )
                self.samples.append(sample)
                self.errors.append(
                    f"{operation} StoreHouse [R{storehouse_id}]: {exc}"
                )
                return None

    def _request(self, operation: str, storehouse_id: int, step: int | None = None) -> tuple[bytes, str, str]:
        transaction_id = f"PERF-{operation}-[R{storehouse_id}]-{uuid.uuid4().hex[:12]}"
        trx_id = f"TRX-{uuid.uuid4().hex[:12]}"
        if operation == "W2002":
            payload = self.builder.create_request_w2002_xml(
                "StoreHouseStatusRequest", transaction_id, trx_id, storehouse_id
            )
        elif operation == "W2003":
            assert step is not None
            payload = self.builder.create_request_w2003_xml(
                "StoreHouseStepCheckRequest", transaction_id, trx_id, storehouse_id, step
            )
        elif operation == "W2004":
            payload = self.builder.create_request_w2004_xml(
                "StoreHouseNGCheckRequest", transaction_id, trx_id, storehouse_id
            )
        elif operation == "W2005":
            payload = self.builder.create_request_w2005_xml(
                "JudgmentCompletionNotificationRequest",
                transaction_id,
                trx_id,
                storehouse_id,
            )
        else:
            raise ValueError(f"unsupported operation: {operation}")
        return payload, transaction_id, trx_id

    def _run_command(
        self,
        operation: str,
        storehouse_id: int,
        step: int | None = None,
        phase: str = "mixed-load",
    ) -> None:
        expected = {
            "W2002": "StoreHouseStatusReply",
            "W2003": "StoreHouseStepCheckReply",
            "W2004": "StoreHouseNGCheckReply",
            "W2005": "JudgmentCompletionNotificationReply",
        }[operation]
        payload, transaction_id, _trx_id = self._request(operation, storehouse_id, step)
        self._send_command(
            operation, storehouse_id, payload, expected, transaction_id, phase
        )

    def _run_alarm(
        self,
        simulator: MPDSimulator,
        storehouse_id: int,
        phase: str = "mixed-load",
    ) -> None:
        transaction_id = f"PERF-W1001-[R{storehouse_id}]-{uuid.uuid4().hex[:12]}"
        start_wall = utc_now()
        start_ns = time.perf_counter_ns()
        after_sequence = len(self.channel.frames)
        simulator.trigger_alarm(self.args.alarm_code)
        try:
            frame = self.channel.wait_for(
                {"AlarmStopReport"},
                after_sequence=after_sequence,
                timeout=self.args.command_timeout_seconds,
            )
            self.samples.append(
                OperationSample(
                    operation="W1001",
                    phase=phase,
                    storehouse_id=storehouse_id,
                    transaction_id=transaction_id,
                    start_wall_time=iso_time(start_wall),
                    end_wall_time=frame.wall_time,
                    latency_ms=round((frame.monotonic_ns - start_ns) / 1_000_000, 6),
                    # A non-zero W1001 return code represents the expected
                    # alarm condition, not a transport/test failure.  The
                    # evidence keeps the return code separately.
                    success=True,
                    reply_name=frame.message_name,
                    return_code=frame.return_code,
                )
            )
        except Exception as exc:
            self.samples.append(
                OperationSample(
                    operation="W1001",
                    phase=phase,
                    storehouse_id=storehouse_id,
                    transaction_id=transaction_id,
                    start_wall_time=iso_time(start_wall),
                    end_wall_time=iso_time(utc_now()),
                    latency_ms=round((time.perf_counter_ns() - start_ns) / 1_000_000, 6),
                    success=False,
                    error=str(exc),
                )
            )
            self.errors.append(f"W1001 StoreHouse [R{storehouse_id}]: {exc}")

    def _wait_for_devices(self) -> None:
        deadline = time.monotonic() + self.args.device_ready_timeout_seconds
        while time.monotonic() < deadline:
            if all(device.ready.is_set() for device in self.devices):
                return
            time.sleep(0.2)
        missing = [
            device.device.serialboard_id
            for device in self.devices
            if not device.ready.is_set()
        ]
        raise TimeoutError(f"MPD simulators did not connect: {missing[:20]}")

    def _device_frame_counts(self) -> dict[str, int]:
        return {
            simulator.device.serialboard_id: simulator.data_frames_sent
            for simulator in self.devices
        }

    def _expected_cell_identities(self) -> set[tuple[str, str, str]]:
        rows = self.mapping.frame[
            self.mapping.frame["StoreHouseID"].isin(self.storehouses)
        ]
        return {
            (
                str(int(row["StoreHouseID"])),
                str(row["PalletPosition"]).upper(),
                str(int(row["Position"])),
            )
            for _, row in rows.iterrows()
        }

    def run(self) -> None:
        try:
            self._preflight()
            self.channel.start()
            for simulator in self.devices:
                simulator.start()
            self._start_ccms()
            self.channel.wait_connected(self.args.ccs_ready_timeout_seconds)
            root_pid = (
                self.ccms_process.pid
                if self.ccms_process is not None
                else self.args.ccms_pid
            )
            self.monitor = HostResourceMonitor(root_pid)
            self.monitor.start()
            self.run_start_wall = utc_now()
            self.generated_cells_at_run_start = sum(
                device.cell_samples_sent for device in self.devices
            )

            for storehouse_id in self.storehouses:
                configured_devices_before = sum(
                    device.configured.is_set() for device in self.devices
                )
                data_frames_before = sum(
                    device.data_frames_sent for device in self.devices
                )
                self._run_command(
                    "W2002", storehouse_id, phase="startup-ramp"
                )
                data_frames_after = sum(
                    device.data_frames_sent for device in self.devices
                )
                self.w2002_startup_overlap_events.append(
                    {
                        "storehouse_id": storehouse_id,
                        "configured_devices_before": configured_devices_before,
                        "data_frames_before": data_frames_before,
                        "data_frames_after": data_frames_after,
                        "data_frames_during_w2002": max(
                            0, data_frames_after - data_frames_before
                        ),
                        "overlapped_with_existing_data": (
                            configured_devices_before > 0
                            and data_frames_after > data_frames_before
                        ),
                    }
                )
            self._wait_for_devices()

            time.sleep(self.args.warmup_seconds)

            # The three settings operations run while the actual MPD devices
            # are already streaming DATA, so this is an application mixed load,
            # not a database-only seed.
            for storehouse_id in self.storehouses:
                for step in (1, 2, 3):
                    self._run_command(
                        "W2003", storehouse_id, step, phase="mixed-setup"
                    )

            self.measurement_window_start_frames = self._device_frame_counts()
            self.measurement_window_start_wall = utc_now()
            deadline = time.monotonic() + self.args.duration_seconds
            next_query = time.monotonic()
            query_index = 0
            next_settings = time.monotonic()
            settings_index = 0
            alarms_sent = 0
            next_alarm = time.monotonic()
            while time.monotonic() < deadline:
                now = time.monotonic()
                if now >= next_query:
                    self._run_command(
                        "W2004",
                        self.storehouses[query_index % len(self.storehouses)],
                        phase="mixed-load",
                    )
                    query_index += 1
                    next_query = (
                        time.monotonic() + self.args.w2004_interval_seconds
                    )
                if now >= next_settings:
                    setting_storehouse = self.storehouses[
                        settings_index % len(self.storehouses)
                    ]
                    self._run_command(
                        "W2003",
                        setting_storehouse,
                        (settings_index % 3) + 1,
                        phase="mixed-load",
                    )
                    settings_index += 1
                    next_settings = (
                        time.monotonic() + self.args.w2003_interval_seconds
                    )
                if alarms_sent < self.args.alarms_per_run and now >= next_alarm:
                    simulator = self.devices[alarms_sent % len(self.devices)]
                    self._run_alarm(
                        simulator,
                        simulator.device.storehouse_id,
                        phase="mixed-load",
                    )
                    alarms_sent += 1
                    next_alarm = (
                        time.monotonic() + self.args.alarm_interval_seconds
                    )
                time.sleep(0.01)
            self.measurement_window_end_wall = utc_now()
            self.measurement_window_end_frames = self._device_frame_counts()

            # Ensure the full-scale result has one measured W2004 per rack,
            # even when the selected sustained interval is short.
            for storehouse_id in self.storehouses:
                self._run_command(
                    "W2004", storehouse_id, phase="finalization"
                )
            for storehouse_id in self.storehouses:
                self._run_command(
                    "W2005", storehouse_id, phase="finalization"
                )
            time.sleep(self.args.post_stop_wait_seconds)
        finally:
            if (
                self.measurement_window_start_wall is not None
                and self.measurement_window_end_wall is None
            ):
                self.measurement_window_end_wall = utc_now()
                self.measurement_window_end_frames = self._device_frame_counts()
            self.run_end_wall = utc_now()
            for simulator in self.devices:
                simulator.stop()
            if self.monitor is not None:
                self.monitor.stop()
            self.channel.close()
            self._stop_ccms()
            try:
                # Query InfluxDB before closing the verifier client; the
                # verification result is part of the evidence package.
                self._write_outputs()
            finally:
                self.influx.close()

    def _stop_ccms(self) -> None:
        if self.ccms_process is None:
            return
        try:
            root = psutil.Process(self.ccms_process.pid)
            children = root.children(recursive=True)
            for process in reversed(children):
                try:
                    process.terminate()
                except psutil.Error:
                    pass
            root.terminate()
            gone, alive = psutil.wait_procs(children + [root], timeout=8)
            for process in alive:
                try:
                    process.kill()
                except psutil.Error:
                    pass
        except (psutil.Error, OSError):
            try:
                self.ccms_process.terminate()
                self.ccms_process.wait(timeout=5)
            except (OSError, subprocess.TimeoutExpired):
                pass
        finally:
            if self.ccms_log_handle is not None:
                self.ccms_log_handle.close()
                self.ccms_log_handle = None

    def _write_outputs(self) -> None:
        monitor_summary = self.monitor.summary() if self.monitor else {}
        measurement_start = self.measurement_window_start_wall
        measurement_end = self.measurement_window_end_wall
        if measurement_start is not None and measurement_end is not None:
            # MPD TimerT1s is second precision and can precede the socket-send
            # wall clock by up to one second. Include that timestamp rounding
            # margin while keeping the sustained test window explicit.
            query_start = measurement_start - timedelta(seconds=1)
            query_end = measurement_end + timedelta(seconds=1)
            verification = self.influx.verify(
                query_start,
                query_end,
                heartbeat_start=self.run_start_wall,
                heartbeat_stop=self.run_end_wall,
            )
            verification["query_window_start"] = iso_time(query_start)
            verification["query_window_end"] = iso_time(query_end)
            verification["query_timestamp_tolerance_seconds"] = 1
            verification["heartbeat_query_window_start"] = iso_time(
                self.run_start_wall
            )
            verification["heartbeat_query_window_end"] = iso_time(
                self.run_end_wall
            )
        else:
            verification = {
                "status": "NOT_RUN",
                "reason": "Sustained measurement window was not reached",
            }
        expected_cell_identities = self._expected_cell_identities()
        observed_cell_identities = set(
            verification.pop("meas_data_cell_identities", [])
        )
        expected_cells_observed = expected_cell_identities & observed_cell_identities
        missing_cell_identities = sorted(
            expected_cell_identities - observed_cell_identities
        )
        unexpected_cell_identities = sorted(
            observed_cell_identities - expected_cell_identities
        )
        persisted_distinct_cells = len(expected_cells_observed)
        verification["meas_data_expected_cells"] = len(expected_cell_identities)
        verification["meas_data_expected_cells_observed"] = persisted_distinct_cells
        verification["meas_data_missing_cells_count"] = len(
            missing_cell_identities
        )
        verification["meas_data_missing_cells_sample"] = missing_cell_identities[:20]
        verification["meas_data_unexpected_cells_count"] = len(
            unexpected_cell_identities
        )
        if verification.get("status") != "OK":
            reason = verification.get("reason") or ", ".join(
                verification.get("errors", [])
            ) or "InfluxDB verification did not complete"
            self.errors.append(f"InfluxDB verification: {reason}")

        def summarize_operations(
            grouped_samples: dict[str, list[OperationSample]],
        ) -> dict[str, dict[str, Any]]:
            result: dict[str, dict[str, Any]] = {}
            for operation, samples in sorted(grouped_samples.items()):
                latencies = [
                    sample.latency_ms
                    for sample in samples
                    if sample.latency_ms is not None
                ]
                success_count = sum(1 for sample in samples if sample.success)
                stores = sorted({str(sample.storehouse_id) for sample in samples})
                successful_stores = sorted(
                    {
                        str(sample.storehouse_id)
                        for sample in samples
                        if sample.success
                    }
                )
                result[operation] = {
                    "count": len(samples),
                    "success": success_count,
                    "errors": len(samples) - success_count,
                    "success_rate_percent": round(
                        success_count / len(samples) * 100, 3
                    ) if samples else None,
                    "storehouse_count": len(stores),
                    "storehouses": stores,
                    "successful_storehouse_count": len(successful_stores),
                    "successful_storehouses": successful_stores,
                    "p50_ms": percentile(latencies, 0.50),
                    "p95_ms": percentile(latencies, 0.95),
                    "p99_ms": percentile(latencies, 0.99),
                    "max_ms": max(latencies) if latencies else None,
                }
            return result

        grouped: dict[str, list[OperationSample]] = {}
        grouped_by_phase: dict[str, dict[str, list[OperationSample]]] = {}
        for sample in self.samples:
            grouped.setdefault(sample.operation, []).append(sample)
            grouped_by_phase.setdefault(sample.phase, {}).setdefault(
                sample.operation, []
            ).append(sample)
        operation_summary = summarize_operations(grouped)
        operation_summary_by_phase = {
            phase: summarize_operations(phase_samples)
            for phase, phase_samples in sorted(grouped_by_phase.items())
        }

        if measurement_start is not None and measurement_end is not None:
            duration_seconds = max(
                0.0, (measurement_end - measurement_start).total_seconds()
            )
            end_frames = self.measurement_window_end_frames or self._device_frame_counts()
            frame_counts = {
                serialboard_id: max(
                    0,
                    end_frames.get(serialboard_id, 0)
                    - self.measurement_window_start_frames.get(serialboard_id, 0),
                )
                for serialboard_id in sorted(self.measurement_window_start_frames)
            }
        else:
            duration_seconds = 0.0
            frame_counts = {device.device.serialboard_id: 0 for device in self.devices}
        generated_frames = sum(frame_counts.values())
        generated_cells = generated_frames * CELL_COUNT_PER_SERIAL_BOARD
        active_devices = sum(count > 0 for count in frame_counts.values())
        cell_count = len(self.devices) * CELL_COUNT_PER_SERIAL_BOARD
        expected_cell_samples = (
            cell_count * self.args.measurement_rate_hz * duration_seconds
        )
        measurement_window = {
            "start": iso_time(measurement_start) if measurement_start else None,
            "end": iso_time(measurement_end) if measurement_end else None,
            "duration_seconds": round(duration_seconds, 3),
            "requested_duration_seconds": self.args.duration_seconds,
            "cell_count": cell_count,
            "target_rate_hz_per_cell": self.args.measurement_rate_hz,
            "expected_cell_samples_at_target_rate": round(expected_cell_samples),
            "generated_data_frames": generated_frames,
            "generated_cell_samples": generated_cells,
            "devices_with_data_frames": active_devices,
            "devices_expected": len(self.devices),
            "per_device_frame_count_min": min(frame_counts.values()) if frame_counts else 0,
            "per_device_frame_count_max": max(frame_counts.values()) if frame_counts else 0,
            "observed_average_rate_hz_per_cell": (
                round(generated_cells / cell_count / duration_seconds, 6)
                if cell_count and duration_seconds > 0
                else None
            ),
            "generated_frames_by_serialboard": frame_counts,
        }
        persisted_points = verification.get("meas_data_voltage_points")
        if isinstance(persisted_points, int) and generated_cells:
            verification["meas_data_persistence_ratio_vs_mpd_window"] = round(
                persisted_points / generated_cells, 6
            )
            if persisted_points == 0:
                self.errors.append(
                    "InfluxDB verification: no meas_data voltage points were "
                    "found in the measured CCMS window"
                )
        if (
            verification.get("status") == "OK"
            and verification.get("heartbeat_p95_ms") is None
        ):
            self.errors.append(
                "InfluxDB verification: no HeartbeatRspTime samples were found"
            )

        mixed_operations = operation_summary_by_phase.get("mixed-load", {})
        startup_w2002 = operation_summary_by_phase.get("startup-ramp", {}).get(
            "W2002", {}
        )
        w2002_overlap_request_count = sum(
            event["overlapped_with_existing_data"]
            for event in self.w2002_startup_overlap_events
        )
        sustained_checks = [
            {
                "check": "84 racks / 168 tasks / 1,008 cells",
                "expected": {"racks": 84, "tasks": 168, "cells": 1008},
                "observed": {
                    "racks": len(self.storehouses),
                    "tasks": len(self.devices),
                    "cells": cell_count,
                },
                "complete": (
                    len(self.storehouses) == 84
                    and len(self.devices) == 168
                    and cell_count == 1008
                ),
            },
            {
                "check": "target rate is 1 point/cell/second",
                "expected": 1.0,
                "observed": self.args.measurement_rate_hz,
                "complete": self.args.measurement_rate_hz == 1.0,
            },
            {
                "check": "CCMS measurement write interval is 1 second",
                "expected": 1.0,
                "observed": self.args.meas_write_interval,
                "complete": self.args.meas_write_interval == 1.0,
            },
            {
                "check": "measurement window and data from all devices recorded",
                "expected": len(self.devices),
                "observed": measurement_window["devices_with_data_frames"],
                "complete": (
                    measurement_start is not None
                    and duration_seconds >= self.args.duration_seconds
                    and active_devices == len(self.devices)
                ),
            },
            {
                "check": "InfluxDB voltage points verified",
                "expected": "> 0",
                "observed": persisted_points,
                "complete": (
                    verification.get("status") == "OK"
                    and isinstance(persisted_points, int)
                    and persisted_points > 0
                ),
            },
            {
                "check": "all 1,008 cell identities persisted",
                "expected": 1008,
                "observed": persisted_distinct_cells,
                "complete": (
                    len(expected_cell_identities) == 1008
                    and persisted_distinct_cells == 1008
                ),
            },
        ]
        mixed_checks = [
            {
                "check": "one W2002 per Rack succeeded, with existing Rack DATA overlapping later starts",
                "expected": {
                    "successful_racks": len(self.storehouses),
                    "overlapped_requests": ">= 1",
                },
                "observed": {
                    "successful_racks": startup_w2002.get(
                        "successful_storehouse_count", 0
                    ),
                    "overlapped_requests": w2002_overlap_request_count,
                    "data_frames_during_w2002": sum(
                        event["data_frames_during_w2002"]
                        for event in self.w2002_startup_overlap_events
                    ),
                },
                "complete": (
                    startup_w2002.get("successful_storehouse_count", 0)
                    >= len(self.storehouses)
                    and w2002_overlap_request_count >= 1
                ),
            },
            {
                "check": "mixed-load W2003 setting succeeded",
                "expected": ">= 1",
                "observed": mixed_operations.get("W2003", {}).get("success", 0),
                "complete": mixed_operations.get("W2003", {}).get("success", 0)
                >= 1,
            },
            {
                "check": "mixed-load W1001 alarm response observed",
                "expected": self.args.alarms_per_run,
                "observed": mixed_operations.get("W1001", {}).get("success", 0),
                "complete": mixed_operations.get("W1001", {}).get("success", 0)
                >= max(1, self.args.alarms_per_run),
            },
            {
                "check": "mixed-load W2004 query succeeded",
                "expected": ">= 1",
                "observed": mixed_operations.get("W2004", {}).get("success", 0),
                "complete": mixed_operations.get("W2004", {}).get("success", 0)
                >= 1,
            },
            {
                "check": "continuous MPD data and persisted voltage points observed",
                "expected": {"active_devices": len(self.devices), "voltage_points": "> 0"},
                "observed": {
                    "active_devices": active_devices,
                    "voltage_points": persisted_points,
                    "distinct_cells": persisted_distinct_cells,
                },
                "complete": (
                    active_devices == len(self.devices)
                    and isinstance(persisted_points, int)
                    and persisted_points > 0
                    and persisted_distinct_cells == 1008
                ),
            },
        ]
        test_results: list[dict[str, Any]] = []
        if self.args.profile == "full-scale":
            for test_info, checks in zip(
                FULL_SCALE_TEST_ITEMS, [sustained_checks, mixed_checks]
            ):
                incomplete_checks = [
                    check["check"] for check in checks if not check["complete"]
                ]
                if incomplete_checks:
                    self.errors.extend(
                        f"{test_info['test_id']} incomplete: {check_name}"
                        for check_name in incomplete_checks
                    )
                test_results.append(
                    {
                        **test_info,
                        "status": (
                            "INCOMPLETE"
                            if incomplete_checks
                            else "COMPLETE_WITH_ERRORS"
                            if any(not sample.success for sample in self.samples)
                            or self.errors
                            else "COMPLETE"
                        ),
                        "checks": checks,
                    }
                )
        incomplete_test_results = any(
            result["status"] == "INCOMPLETE" for result in test_results
        )
        summary = {
            "status": (
                "INCOMPLETE"
                if incomplete_test_results
                else "EXECUTED_WITH_ERRORS"
                if self.errors
                else "EXECUTED"
            ),
            "profile": self.args.profile,
            "test_items": (
                FULL_SCALE_TEST_ITEMS if self.args.profile == "full-scale" else []
            ),
            "test_results": test_results,
            "configuration": {
                "ccs_host": self.args.ccs_host,
                "ccs_port": self.args.ccs_port,
                "mpd_host": self.args.mpd_host,
                "requested_mixed_duration_seconds": self.args.duration_seconds,
                "warmup_seconds": self.args.warmup_seconds,
                "post_stop_wait_seconds": self.args.post_stop_wait_seconds,
                "measurement_rate_hz_per_cell": self.args.measurement_rate_hz,
                "measurement_write_interval_seconds": self.args.meas_write_interval,
                "w2003_interval_seconds": self.args.w2003_interval_seconds,
                "w2004_interval_seconds": self.args.w2004_interval_seconds,
                "alarm_interval_seconds": self.args.alarm_interval_seconds,
                "alarms_per_run": self.args.alarms_per_run,
                "command_timeout_seconds": self.args.command_timeout_seconds,
                "influx_url": self.args.influx_url,
                "influx_org": self.args.influx_org,
                "influx_bucket": self.args.influx_bucket,
            },
            "storehouses": self.storehouses,
            "rack_count": len(self.storehouses),
            "task_count": len(self.devices),
            "cell_count": len(self.devices) * CELL_COUNT_PER_SERIAL_BOARD,
            "measurement_rate_hz_per_cell_target": self.args.measurement_rate_hz,
            "measurement_write_interval_seconds": self.args.meas_write_interval,
            "run_start": iso_time(self.run_start_wall),
            "run_end": iso_time(self.run_end_wall),
            "measurement_window": measurement_window,
            "w2002_startup_overlap": {
                "requests": len(self.w2002_startup_overlap_events),
                "requests_with_existing_data_overlap": w2002_overlap_request_count,
                "data_frames_during_requests": sum(
                    event["data_frames_during_w2002"]
                    for event in self.w2002_startup_overlap_events
                ),
                "events": self.w2002_startup_overlap_events,
                "note": (
                    "CCMS keeps each W2002-created task active and rejects a duplicate "
                    "W2002 for that Rack. Each Rack is therefore started once; later "
                    "Rack starts overlap DATA from earlier Racks."
                ),
            },
            "measurement_cells_generated_by_mpd_simulators_in_window": generated_cells,
            "operation_summary": operation_summary,
            "operation_summary_by_phase": operation_summary_by_phase,
            "verification": verification,
            "resource_summary": monitor_summary,
            "errors": self.errors,
            "limitations": [
                "Internal queue/task spans require application instrumentation; this runner measures external protocol spans.",
                "Formal PASS/FAIL thresholds must come from the approved performance specification.",
            ],
        }
        (self.output_dir / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        with (self.output_dir / "samples.csv").open(
            "w", newline="", encoding="utf-8"
        ) as handle:
            fields = list(OperationSample.__dataclass_fields__)
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            for sample in self.samples:
                writer.writerow(asdict(sample))
        with (self.output_dir / "ccs_frames.jsonl").open(
            "w", encoding="utf-8"
        ) as handle:
            for frame in self.channel.frames:
                handle.write(
                    json.dumps(
                        {
                            "sequence": frame.sequence,
                            "monotonic_ns": frame.monotonic_ns,
                            "wall_time": frame.wall_time,
                            "message_name": frame.message_name,
                            "transaction_id": frame.transaction_id,
                            "trx_id": frame.trx_id,
                            "return_code": frame.return_code,
                            "payload": frame.payload.decode("utf-8", errors="replace"),
                        },
                        ensure_ascii=False,
                    )
                    + "\n"
                )
        with (self.output_dir / "host_metrics.csv").open(
            "w", newline="", encoding="utf-8"
        ) as handle:
            rows = self.monitor.samples if self.monitor else []
            if rows:
                writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
        (self.output_dir / "report.md").write_text(
            self._render_report(summary), encoding="utf-8"
        )
        self.outputs_written = True

    def _render_report(self, summary: dict) -> str:
        lines = [
            "# Real CCMS End-to-End Performance Test Report",
            "",
            "This report was generated by `ccms_e2e_performance_test.py`. "
            "The workload was sent through the CCMS XML and MPD framed-JSON "
            "interfaces; the runner did not write `meas_data` directly.",
            "",
            f"- Status: `{summary['status']}`",
            f"- Profile: `{summary['profile']}`",
            f"- Racks/Tasks/Cells: {summary['rack_count']} / {summary['task_count']} / {summary['cell_count']}",
            f"- Run window: `{summary['run_start']}` to `{summary['run_end']}`",
            f"- Sustained measurement window: `{summary['measurement_window']['start']}` "
            f"to `{summary['measurement_window']['end']}` "
            f"({summary['measurement_window']['duration_seconds']} s)",
            f"- Target measurement rate: `{summary['measurement_rate_hz_per_cell_target']}` point/cell/s",
            f"- Generated cell samples in that window: `{summary['measurement_window']['generated_cell_samples']}`",
            f"- Expected cell samples at target rate: `{summary['measurement_window']['expected_cell_samples_at_target_rate']}`",
            f"- Devices that sent DATA: `{summary['measurement_window']['devices_with_data_frames']}/"
            f"{summary['measurement_window']['devices_expected']}`",
            "",
            "## Test item coverage",
            "",
            "`COMPLETE` means the requested workload and its evidence were captured. "
            "Formal performance acceptance still depends on approved thresholds.",
            "",
            "| Test ID | Test name | Execution evidence |",
            "|---|---|---|",
        ]
        for result in summary["test_results"]:
            lines.append(
                f"| {result['test_id']} | {result['test_name']} | {result['status']} |"
            )
        if not summary["test_results"]:
            lines.append("| — | No formal PT ID is assigned to this profile | Baseline only |")
        lines.extend(
            [
                "",
                "## Effective configuration",
                "",
                "```json",
                json.dumps(summary["configuration"], ensure_ascii=False, indent=2),
                "```",
                "",
                "## Protocol operation results",
                "",
                "All phases are recorded in `samples.csv`; totals below include setup, "
                "mixed load, and finalization.",
                "",
                "| Operation | Count | Success | Errors | Success % | p50 ms | p95 ms | p99 ms | Max ms |",
                "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
            ]
        )
        for operation, result in summary["operation_summary"].items():
            lines.append(
                f"| {operation} | {result['count']} | {result['success']} | "
                f"{result['errors']} | {result['success_rate_percent']}% | "
                f"{result['p50_ms']} | {result['p95_ms']} | "
                f"{result['p99_ms']} | {result['max_ms']} |"
            )
        lines.extend(
            [
                "",
                "### Results by phase",
                "",
                "| Phase | Operation | Count | Success | Errors | p95 ms |",
                "|---|---|---:|---:|---:|---:|",
            ]
        )
        for phase, operations in summary["operation_summary_by_phase"].items():
            for operation, result in operations.items():
                lines.append(
                    f"| {phase} | {operation} | {result['count']} | "
                    f"{result['success']} | {result['errors']} | {result['p95_ms']} |"
                )
        lines.extend(
            [
                "",
                "### W2002 and measurement-data overlap",
                "",
                f"- W2002 startup requests: `{summary['w2002_startup_overlap']['requests']}`",
                f"- Requests overlapping existing Rack DATA: `{summary['w2002_startup_overlap']['requests_with_existing_data_overlap']}`",
                f"- DATA frames observed during W2002 requests: `{summary['w2002_startup_overlap']['data_frames_during_requests']}`",
                "- CCMS rejects duplicate W2002 requests while a Rack task is active. "
                "The test starts each Rack once and records DATA overlap while later Racks start.",
                "",
                "## Sustained measurement result",
                "",
                f"- Requested duration: `{summary['measurement_window']['requested_duration_seconds']} s`",
                f"- Actual measured duration: `{summary['measurement_window']['duration_seconds']} s`",
                f"- Observed average rate: `{summary['measurement_window']['observed_average_rate_hz_per_cell']} point/cell/s`",
                f"- Per-device DATA frames: `{summary['measurement_window']['per_device_frame_count_min']}` minimum, "
                f"`{summary['measurement_window']['per_device_frame_count_max']}` maximum",
                f"- InfluxDB `meas_data.voltage` points: `{summary['verification'].get('meas_data_voltage_points')}`",
                f"- Expected cell identities persisted: `{summary['verification'].get('meas_data_expected_cells_observed')}/"
                f"{summary['verification'].get('meas_data_expected_cells')}`",
                f"- Persisted / generated ratio: `{summary['verification'].get('meas_data_persistence_ratio_vs_mpd_window')}`",
                "",
                "The database query uses a one-second timestamp margin because MPD "
                "measurement timestamps have one-second precision.",
            ]
        )
        if summary["test_results"]:
            lines.extend(
                [
                    "",
                    "## Test completeness checks",
                    "",
                    "| Test ID | Check | Expected | Observed | Complete |",
                    "|---|---|---|---|---|",
                ]
            )
            for result in summary["test_results"]:
                for check in result["checks"]:
                    lines.append(
                        f"| {result['test_id']} | {check['check']} | "
                        f"`{json.dumps(check['expected'], ensure_ascii=False)}` | "
                        f"`{json.dumps(check['observed'], ensure_ascii=False)}` | "
                        f"{'Yes' if check['complete'] else 'No'} |"
                    )
        lines.extend(
            [
                "",
                "## Persistence verification",
                "",
                "```json",
                json.dumps(summary["verification"], ensure_ascii=False, indent=2),
                "```",
                "",
                "## Resource summary",
                "",
                "```json",
                json.dumps(summary["resource_summary"], ensure_ascii=False, indent=2),
                "```",
                "",
                "## Errors",
                "",
            ]
        )
        if summary["errors"]:
            lines.extend(f"- {error}" for error in summary["errors"])
        else:
            lines.append("- None")
        lines.extend(
            [
                "",
                "## Evidence files",
                "",
                "- `summary.json`",
                "- `samples.csv` (includes phase, response code, latency, and result)",
                "- `ccs_frames.jsonl`",
                "- `host_metrics.csv`",
                "- `ccms_process.log` when `--start-ccms` was used",
                "",
                "## Acceptance status",
                "",
                "This report records workload coverage and measured values. It does "
                "not claim performance PASS/FAIL because no approved numeric limits "
                "were supplied. Internal queue/task spans are not inferred from "
                "database write latency.",
            ]
        )
        return "\n".join(lines) + "\n"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the real CCMS XML/MPD end-to-end performance workload."
    )
    parser.add_argument("--profile", choices=("baseline", "full-scale"), default="baseline")
    parser.add_argument("--rack-count", type=int, default=None)
    parser.add_argument("--mapping", default=str(CORE_ROOT / "db" / "ServerMap.csv"))
    parser.add_argument("--ccs-host", default=DEFAULT_CCS_HOST)
    parser.add_argument("--ccs-port", type=int, default=DEFAULT_CCS_PORT)
    parser.add_argument(
        "--mpd-host",
        default=DEFAULT_CCS_HOST,
        help="Host where FlowControl listens; use loopback for the local MPD simulator",
    )
    parser.add_argument("--start-ccms", action="store_true")
    parser.add_argument(
        "--ccms-pid",
        type=int,
        default=None,
        help="PID to monitor when CCMS is already running",
    )
    parser.add_argument("--ccms-script", default=str(CORE_ROOT / "main" / "ccms.py"))
    parser.add_argument("--duration-seconds", type=float, default=60.0)
    parser.add_argument("--warmup-seconds", type=float, default=10.0)
    parser.add_argument("--post-stop-wait-seconds", type=float, default=5.0)
    parser.add_argument("--measurement-rate-hz", type=float, default=1.0)
    parser.add_argument("--meas-write-interval", type=float, default=1.0)
    parser.add_argument("--w2004-interval-seconds", type=float, default=5.0)
    parser.add_argument("--w2003-interval-seconds", type=float, default=60.0)
    parser.add_argument("--alarms-per-run", type=int, default=1)
    parser.add_argument("--alarm-interval-seconds", type=float, default=30.0)
    parser.add_argument("--alarm-code", type=int, default=2)
    parser.add_argument("--command-timeout-seconds", type=float, default=60.0)
    parser.add_argument("--ccs-ready-timeout-seconds", type=float, default=60.0)
    parser.add_argument("--device-ready-timeout-seconds", type=float, default=120.0)
    parser.add_argument("--influx-url", default=DEFAULT_INFLUX_URL)
    parser.add_argument("--influx-org", default=DEFAULT_INFLUX_ORG)
    parser.add_argument("--influx-bucket", default=DEFAULT_INFLUX_BUCKET)
    parser.add_argument("--influx-token-file", default=None)
    parser.add_argument("--influx-timeout-seconds", type=float, default=120.0)
    parser.add_argument("--output-dir", default=str(REPO_ROOT / "artifacts" / "performance"))
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args(argv)


def validate_args(args: argparse.Namespace) -> None:
    if args.start_ccms and args.ccms_pid is not None:
        raise SystemExit("use only one of --start-ccms and --ccms-pid")
    if args.duration_seconds <= 0:
        raise SystemExit("--duration-seconds must be greater than zero")
    if not 1 <= args.ccs_port <= 65535:
        raise SystemExit("--ccs-port must be between 1 and 65535")
    if args.warmup_seconds < 0:
        raise SystemExit("--warmup-seconds must not be negative")
    if args.measurement_rate_hz <= 0:
        raise SystemExit("--measurement-rate-hz must be greater than zero")
    if args.meas_write_interval <= 0:
        raise SystemExit("--meas-write-interval must be greater than zero")
    if (
        args.w2004_interval_seconds <= 0
        or args.w2003_interval_seconds <= 0
        or args.alarm_interval_seconds <= 0
    ):
        raise SystemExit("workload intervals must be greater than zero")
    if args.alarms_per_run < 0:
        raise SystemExit("--alarms-per-run must not be negative")


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    validate_args(args)
    runner = RealCCMSPerformanceRunner(args)
    if args.dry_run:
        print(
            json.dumps(
                {
                    "profile": args.profile,
                    "test_items": (
                        FULL_SCALE_TEST_ITEMS if args.profile == "full-scale" else []
                    ),
                    "rack_count": len(runner.storehouses),
                    "task_count": len(runner.devices),
                    "cell_count": len(runner.devices) * CELL_COUNT_PER_SERIAL_BOARD,
                    "storehouses": runner.storehouses,
                    "mapping": str(runner.mapping.path),
                    "would_start_ccms": args.start_ccms,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    try:
        runner.run()
    except Exception as exc:  # pragma: no cover - external environment diagnostic
        runner.errors.append(type(exc).__name__ + ": " + str(exc))
        runner.errors.append(traceback.format_exc())
        try:
            runner._stop_ccms()
            runner.channel.close()
            for device in runner.devices:
                device.stop()
            try:
                if not runner.outputs_written:
                    runner._write_outputs()
            finally:
                runner.influx.close()
        except Exception:
            pass
        print(f"Real CCMS performance run failed: {exc}", file=sys.stderr)
        print(f"Evidence directory: {runner.output_dir}", file=sys.stderr)
        return 1
    print(f"Evidence directory: {runner.output_dir}")
    return 0 if not runner.errors else 2


if __name__ == "__main__":
    raise SystemExit(main())
