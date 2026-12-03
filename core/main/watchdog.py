"""Start and supervise the applications registered in the Watchdog table."""

from datetime import datetime
import json
import logging
import os
from pathlib import Path
import re
import shlex
import subprocess  # noqa: S404
import sys
import threading
import time

import pandas as pd
import psutil
from sqlalchemy import text


_PROCESS_LAUNCH_LOCK = threading.RLock()


class appManager:
    """Start, monitor, restart, and stop configured Python applications."""

    PROCESS_TREE_LOG_LIMIT = 5

    def __init__(self):
        self.base_dir = Path(__file__).resolve().parents[2]
        self.log_dir = self.base_dir / "logs"
        self.service_log_dir = self.log_dir / "services"
        self._processes = {}
        self._start_reasons = {}
        self._process_tree_snapshots = {}
        self._os_restart_status = "unknown"
        self._os_restart_pending = False
        self.initialized = False
        self.logger_api = None
        self.logging = logging.getLogger(__name__)
        self.mssql_obj = None
        self.influxdb_obj = None

        sys.path.append(str(self.base_dir / "core"))
        from balps.log_mgr import logging_api
        from balps.mssql_mgr import mssql_api
        from balps.influxdb_mgr import influxdb_api

        try:
            self.logger_api = logging_api(
                filename=str(self.log_dir / "watchdog"),
                backup_count=7,
            )
            self.logging = self.logger_api.get_logger()
            self._os_restart_status = self._detect_os_restart()
            if self._os_restart_status == "restarted":
                startup_message = "OS reboot detected since previous Watchdog run"
            elif self._os_restart_status == "unchanged":
                startup_message = "Watchdog restarted; OS boot time unchanged"
            else:
                startup_message = "Watchdog started; OS boot time comparison unavailable"
            self._write_event(
                "INFO",
                f"{startup_message} | PID {os.getpid()}",
            )
            self.mssql_obj = mssql_api()
            self.influxdb_obj = influxdb_api()
            self.influxdb_obj.create_connect()
            self.mssql_obj.create_db_connect_pd()
            self.mssql_obj.wait_mssql_ready()

            # Leave live applications running when the watchdog itself is
            # restarted. Only services whose PID has ended are queued again.
            self.recover_active_apps()
            self.initialized = True
        except Exception:
            self._write_event(
                "ERROR",
                f"Watchdog initialization failed\n{self._exception_details()}",
                bucket="system",
            )

    @staticmethod
    def _exception_details():
        import traceback

        return traceback.format_exc().rstrip()

    @staticmethod
    def _value(app, key, default=None):
        try:
            value = app.get(key, default)
        except AttributeError:
            try:
                value = app[key]
            except (KeyError, TypeError, IndexError):
                return default
        return default if value is None else value

    @staticmethod
    def _uuid(app):
        return str(appManager._value(app, "app_uuid", "")).strip()

    @staticmethod
    def _name(app):
        return str(appManager._value(app, "app_name", "unknown")).strip() or "unknown"

    @staticmethod
    def _reason_parts(reason):
        """Normalize internal restart metadata for a short lifecycle log."""
        if isinstance(reason, dict):
            return (
                reason.get("category", "start"),
                reason.get("detail", ""),
            )

        value = str(reason or "").strip()
        normalized = value.casefold()
        if "crash" in normalized or "python exception" in normalized:
            return "crash", value
        if "manual" in normalized:
            return "manual", value
        if "automatic" in normalized or "retry" in normalized:
            return "automatic", value
        return "start", value

    @staticmethod
    def _display_app_name(app_name):
        return "CCMS" if str(app_name).casefold() == "ccms" else str(app_name)

    def _detect_os_restart(self):
        """Compare OS boot time with the value saved by the previous watchdog."""
        state_path = self.log_dir / "watchdog_state.json"
        try:
            current_boot_time = int(psutil.boot_time())
        except (OSError, TypeError, ValueError, psutil.Error):
            return "unknown"

        previous_boot_time = None
        pending_os_restart = False
        try:
            state = json.loads(state_path.read_text(encoding="utf-8"))
            previous_boot_time = int(state["boot_time"])
            pending_os_restart = bool(state.get("pending_os_restart", False))
        except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError):
            pass

        if previous_boot_time is None:
            status = "restarted" if pending_os_restart else "unknown"
        elif previous_boot_time != current_boot_time:
            status = "restarted"
            pending_os_restart = True
        elif pending_os_restart:
            # Keep the reboot signal across a fast Watchdog restart until CCMS
            # has been recovered or successfully started.
            status = "restarted"
        else:
            status = "unchanged"

        self._os_restart_pending = pending_os_restart
        self._save_watchdog_state(current_boot_time, pending_os_restart)
        return status

    def _save_watchdog_state(self, boot_time, pending_os_restart):
        state_path = self.log_dir / "watchdog_state.json"
        try:
            self.log_dir.mkdir(parents=True, exist_ok=True)
            temp_path = state_path.with_suffix(".tmp")
            temp_path.write_text(
                json.dumps(
                    {
                        "boot_time": int(boot_time),
                        "pending_os_restart": bool(pending_os_restart),
                    }
                ),
                encoding="utf-8",
            )
            os.replace(temp_path, state_path)
        except OSError:
            self.logging.warning("Could not save OS boot time for watchdog startup detection")

    def _clear_os_restart_pending(self):
        """Consume the reboot marker after CCMS recovery has completed."""
        try:
            current_boot_time = int(psutil.boot_time())
        except (OSError, TypeError, ValueError, psutil.Error):
            return

        self._save_watchdog_state(current_boot_time, False)
        self._os_restart_pending = False

    def _start_event_message(self, app, pid, launcher_pid, reason):
        app_name = self._display_app_name(self._name(app))
        category, detail = self._reason_parts(reason)
        if category == "crash":
            summary = f"{app_name} crashed; Watchdog restarted it"
        elif category == "watchdog_detected_exit":
            summary = f"Watchdog detected {app_name} stopped and restarted it"
        elif category == "watchdog_recovery":
            summary = f"{app_name} service restarted manually"
        elif category == "os_restart":
            summary = f"{app_name} service restarted automatically"
        elif category == "manual":
            summary = f"{app_name} service restarted manually"
        elif category == "automatic":
            summary = f"{app_name} service restarted automatically"
        elif category == "unknown":
            summary = f"{app_name} service restarted"
        else:
            summary = f"{app_name} service started"

        process_info = f"PID {pid}"
        if launcher_pid != pid:
            process_info += f" | launcher PID {launcher_pid}"
        parts = [summary, process_info]
        child_pids = self._format_child_pids(pid)
        if child_pids:
            parts.append(f"child PIDs {child_pids}")
        if detail and category not in {"manual", "watchdog_recovery", "os_restart"}:
            parts.append(f"Reason: {detail}")
        return " | ".join(parts)

    def _write_event(self, level, message, bucket="all"):
        """Write lifecycle events to the watchdog file and InfluxDB when ready."""
        logger_method = getattr(self.logging, level.lower(), self.logging.info)
        logger_method(message)

        if self.influxdb_obj is not None and bucket:
            try:
                self.influxdb_obj.write_log_influxdb(level, message, bucket)
            except Exception:
                # The local rotating file remains the source of truth if the
                # metrics/logging service is temporarily unavailable.
                self.logging.error(
                    "Could not forward watchdog event to InfluxDB: %s", message
                )

    def _app_log_path(self, app):
        safe_name = "".join(
            char if char.isalnum() or char in "-_." else "_"
            for char in self._name(app)
        ).strip("._") or "app"
        return self.service_log_dir / f"{safe_name[:80]}.log"

    @staticmethod
    def _command_tokens(command):
        if not str(command or "").strip():
            raise ValueError("launch_command is empty")
        tokens = shlex.split(str(command), posix=(os.name != "nt"))
        return [token.strip().strip('"') for token in tokens if token.strip()]

    @staticmethod
    def _looks_like_python(executable):
        basename = executable.replace("\\", "/").rsplit("/", 1)[-1].lower()
        return (
            basename in {"python", "python.exe", "pythonw.exe", "py", "py.exe"}
            or basename.startswith("python3")
        )

    def _build_app_command(self, app):
        """Build a direct Python argv so Popen.pid is the service's real PID."""
        args = self._command_tokens(self._value(app, "launch_command", ""))
        if self._looks_like_python(args[0]):
            args = args[1:]
            # ``py -3 script.py`` selects a Python version; this watchdog
            # already runs the configured venv interpreter, so drop that flag.
            if args and args[0].lower() in {"-2", "-3"}:
                args = args[1:]
        elif not args[0].lower().endswith(".py") and args[0].lower() != "-m":
            raise ValueError(
                "launch_command must name a Python interpreter, .py script, or -m module"
            )
        if not args:
            raise ValueError("launch_command does not include a Python script or module")
        return [sys.executable, "-u", *args]

    @staticmethod
    def _popen_service(command, **kwargs):
        """Avoid inheriting VS Code's debugpy process wrapper for child services."""
        winapi = getattr(subprocess, "_winapi", None)
        original_create_process = getattr(winapi, "original_CreateProcess", None)
        patched_create_process = getattr(winapi, "CreateProcess", None)
        if original_create_process is None or patched_create_process is None:
            return subprocess.Popen(command, **kwargs)

        # debugpy patches the Win32 CreateProcess call to replace Python child
        # commands with pydevd.py --file ... . Temporarily use its saved native
        # function so the service command and Popen.pid refer to the real app.
        with _PROCESS_LAUNCH_LOCK:
            winapi.CreateProcess = original_create_process
            try:
                return subprocess.Popen(command, **kwargs)
            finally:
                winapi.CreateProcess = patched_create_process

    def _resolve_started_process(self, process, app, wait_timeout=0.75):
        """Prefer the Python actually executing the script over a venv launcher."""
        deadline = time.monotonic() + wait_timeout
        matched_process = None
        while True:
            matched_process = self._find_service_process(process.pid, app)
            if matched_process is not None and matched_process.pid != process.pid:
                return matched_process
            if process.poll() is not None or time.monotonic() >= deadline:
                return matched_process
            time.sleep(0.025)

    def fetch_app(self):
        """Return inactive applications and every active application to monitor."""
        try:
            query = """
                SELECT * FROM Watchdog
                WHERE (is_delete = 0)
                   OR (is_delete = 1 AND active = 1)
                ORDER BY watchdog_id ASC
            """
            app_list = self.mssql_obj.query_db_pd(query)
            if app_list is None:
                app_list = pd.DataFrame()
            inactive = app_list[
                (app_list["is_delete"] == 0) & (app_list["active"] == 0)
            ]
            active = app_list[app_list["active"] == 1]
            return inactive, active
        except Exception:
            self._write_event(
                "ERROR",
                f"fetch_app failed\n{self._exception_details()}",
                bucket="system",
            )
            return pd.DataFrame(), pd.DataFrame()

    def fetch_active_apps(self):
        try:
            apps = self.mssql_obj.query_db_pd(
                "SELECT * FROM Watchdog WHERE is_delete = 0 AND active = 1"
            )
            return apps if apps is not None else pd.DataFrame()
        except Exception:
            self._write_event(
                "ERROR",
                f"fetch_active_apps failed\n{self._exception_details()}",
                bucket="system",
            )
            return pd.DataFrame()

    def run_app(self, app, reason=None):
        """Launch one service and persist the PID of its Python interpreter."""
        app_name = self._name(app)
        app_uuid = self._uuid(app)
        reason = reason or self._start_reasons.pop(
            app_uuid,
            {"category": "start", "detail": ""},
        )
        log_path = self._app_log_path(app)
        command = None

        try:
            command = self._build_app_command(app)
            self.service_log_dir.mkdir(parents=True, exist_ok=True)
            with log_path.open("a", encoding="utf-8", buffering=1) as service_log:
                service_log.write(
                    "\n"
                    f"==== SERVICE START {datetime.now().isoformat(timespec='seconds')} | "
                    f"{app_name} | watchdog PID {os.getpid()} ====\n"
                )
                service_log.flush()
                process = self._popen_service(
                    command,
                    cwd=str(self.base_dir),
                    stdout=service_log,
                    stderr=subprocess.STDOUT,
                )

            self._processes[app_uuid] = process
            last_exec_time = datetime.now()
            app_process = self._resolve_started_process(process, app)
            pid = app_process.pid if app_process is not None else process.pid
            self._set_app_pid(app, pid)
            if self.update_app_active(app_uuid, app_name, pid, last_exec_time) is False:
                self._terminate_process_tree(pid, app)
                self._processes.pop(app_uuid, None)
                self._start_reasons[app_uuid] = "automatic retry after database update failure"
                return None

            self._process_tree_snapshots[app_uuid] = self._format_process_tree(pid)
            message = self._start_event_message(
                app,
                pid,
                process.pid,
                reason,
            )
            self._write_event("INFO", message)
            if (
                getattr(self, "_os_restart_pending", False)
                and app_name.casefold() == "ccms"
            ):
                self._clear_os_restart_pending()
            return process
        except Exception as exc:
            try:
                self.service_log_dir.mkdir(parents=True, exist_ok=True)
                with log_path.open("a", encoding="utf-8") as service_log:
                    service_log.write(
                        f"START FAILURE {datetime.now().isoformat(timespec='seconds')} | "
                        f"{app_name} | {type(exc).__name__}: {exc}\n"
                    )
            except OSError:
                pass
            category, reason_detail = self._reason_parts(reason)
            display_name = self._display_app_name(app_name)
            if category == "crash":
                summary = f"{display_name} crashed; Watchdog could not restart the service"
            elif category == "manual":
                summary = f"{display_name} manual service restart failed"
            elif category == "automatic":
                summary = f"{display_name} automatic service restart failed"
            else:
                summary = f"{display_name} service restart failed"
            parts = [summary, f"Start error: {type(exc).__name__}: {exc}"]
            if reason_detail and category not in {"manual", "watchdog_recovery", "os_restart"}:
                parts.append(f"Previous status: {reason_detail}")
            message = " | ".join(parts)
            self._write_event("ERROR", message, bucket="system")
            self._start_reasons[app_uuid] = {
                "category": "automatic",
                "detail": f"Previous launch failed: {type(exc).__name__}: {exc}",
            }
            return None

    @staticmethod
    def _set_app_pid(app, pid):
        try:
            app["pid"] = pid
        except (TypeError, AttributeError):
            pass

    def update_app_active(self, app_uuid, app_name, pid, last_exec_time):
        try:
            sql_cmd = text("""
                UPDATE Watchdog
                SET pid = :pid, last_exec_time = :last_exec, active = :active
                WHERE app_uuid = :app_uuid
            """)
            self.mssql_obj.update_db_pd(
                sql_cmd,
                {
                    "pid": pid,
                    "last_exec": last_exec_time,
                    "active": 1,
                    "app_uuid": app_uuid,
                },
            )
            return True
        except Exception:
            self._write_event(
                "ERROR",
                f"Could not mark App {app_name} active\n{self._exception_details()}",
                bucket="system",
            )
            return False

    def update_app_pid(self, app_uuid, app_name, pid):
        """Update a recovered service from a legacy shell PID to its Python PID."""
        try:
            sql_cmd = text("UPDATE Watchdog SET pid = :pid WHERE app_uuid = :app_uuid")
            self.mssql_obj.update_db_pd(sql_cmd, {"pid": pid, "app_uuid": app_uuid})
        except Exception:
            self._write_event(
                "ERROR",
                f"Could not update App {app_name} PID to {pid}\n{self._exception_details()}",
                bucket="system",
            )

    def update_app_inactive(self, app_uuid, app_name):
        try:
            sql_cmd = text("""
                UPDATE Watchdog SET active = :inactive
                WHERE app_uuid = :app_uuid
            """)
            self.mssql_obj.update_db_pd(
                sql_cmd,
                {"inactive": 0, "app_uuid": app_uuid},
            )
        except Exception:
            self._write_event(
                "ERROR",
                f"Could not mark App {app_name} inactive\n{self._exception_details()}",
                bucket="system",
            )

    def _launch_target(self, app):
        """Return the configured script path or module used to identify a PID."""
        try:
            args = self._command_tokens(self._value(app, "launch_command", ""))
        except (TypeError, ValueError):
            return None
        if args and self._looks_like_python(args[0]):
            args = args[1:]
        for index, token in enumerate(args):
            if token == "-m" and index + 1 < len(args):
                return ("module", args[index + 1])
            if token.lower().endswith(".py"):
                path = Path(token)
                if not path.is_absolute():
                    path = self.base_dir / path
                return ("script", os.path.normcase(os.path.abspath(path)))
        return None

    def _process_matches_app(self, process, app):
        target = self._launch_target(app)
        if target is None:
            return False
        try:
            command_line = process.cmdline()
            executable = process.name().lower()
        except (psutil.AccessDenied, psutil.NoSuchProcess, psutil.ZombieProcess):
            return False
        if not (executable.startswith("python") or executable in {"py.exe", "py"}):
            return False

        target_type, target_value = target
        if target_type == "module":
            return any(token == target_value for token in command_line)

        for token in command_line:
            clean = token.strip().strip('"')
            if not clean.lower().endswith(".py"):
                continue
            path = Path(clean)
            if not path.is_absolute():
                path = self.base_dir / path
            if os.path.normcase(os.path.abspath(path)) == target_value:
                return True
        return False

    def _find_service_process(self, pid, app):
        """Resolve a service PID, including Python below a legacy cmd.exe PID."""
        try:
            root = psutil.Process(int(pid))
            candidates = [root, *root.children(recursive=True)]
        except (TypeError, ValueError, psutil.NoSuchProcess, psutil.AccessDenied):
            return None
        for process in reversed(candidates):
            try:
                if self._process_matches_app(process, app):
                    return process
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                continue
        return None

    @staticmethod
    def _pid_exists(pid):
        try:
            if pid is None or int(pid) <= 0:
                return False
            process = psutil.Process(int(pid))
            return process.is_running() and process.status() != psutil.STATUS_ZOMBIE
        except (TypeError, ValueError, psutil.NoSuchProcess, psutil.ZombieProcess):
            return False
        except psutil.AccessDenied:
            return True

    def _format_process_tree(self, pid):
        try:
            root = psutil.Process(int(pid))
            processes = [root, *root.children(recursive=True)]
        except (TypeError, ValueError, psutil.NoSuchProcess, psutil.AccessDenied):
            return f"PID {pid} (Python; spawned directly)"

        entries = []
        for process in processes:
            try:
                entries.append(
                    f"PID {process.pid} PPID {process.ppid()} {process.name()}"
                )
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                continue
        if not entries:
            return f"PID {pid} (Python; spawned directly)"
        shown = entries[: self.PROCESS_TREE_LOG_LIMIT]
        omitted = len(entries) - len(shown)
        summary = " -> ".join(shown)
        if omitted:
            summary += f" -> ... ({omitted} more process(es) omitted)"
        return summary

    def _format_child_pids(self, pid):
        try:
            root = psutil.Process(int(pid))
            children = root.children(recursive=True)
        except (TypeError, ValueError, psutil.NoSuchProcess, psutil.AccessDenied):
            return ""

        child_pids = []
        for child in children[: self.PROCESS_TREE_LOG_LIMIT]:
            try:
                child_pids.append(str(child.pid))
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                continue
        omitted = len(children) - len(child_pids)
        result = ", ".join(child_pids)
        if omitted:
            result += f"，另有 {omitted} 個未列出"
        return result

    def _tail_service_log(self, app):
        """Summarize the latest run without copying repetitive service output."""
        path = self._app_log_path(app)
        record_prefix = re.compile(
            r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)? "
            r"(?P<level>DEBUG|INFO|WARNING|ERROR|CRITICAL)\s+(?P<message>.*)$",
            re.IGNORECASE,
        )
        exception_pattern = re.compile(
            r"^(?:[\w.]+(?:Error|Exception|Interrupt|Exit|Failure|Warning)|"
            r"SystemExit|KeyboardInterrupt)(?::|$)"
        )
        latest_exception = None
        latest_error = None
        traceback_lines = None

        def finish_traceback(block):
            if not block:
                return None
            candidates = [line.strip() for line in block if line.strip()]
            exception_line = next(
                (line for line in reversed(candidates) if exception_pattern.match(line)),
                next(
                    (
                        line
                        for line in reversed(candidates)
                        if not line.startswith(("Traceback", "File "))
                    ),
                    "Python process crashed",
                ),
            )
            return f"Python exception: {exception_line[:300]}"

        try:
            with path.open("r", encoding="utf-8", errors="replace") as service_log:
                for raw_line in service_log:
                    line = raw_line.rstrip("\r\n")
                    if line.startswith(("==== SERVICE START ", "==== 服務啟動 ")):
                        latest_exception = None
                        latest_error = None
                        traceback_lines = None
                        continue

                    if "Traceback (most recent call last):" in line:
                        traceback_lines = [line]
                        continue

                    match = record_prefix.match(line)
                    if traceback_lines is not None:
                        if match:
                            latest_exception = finish_traceback(traceback_lines)
                            traceback_lines = None
                        else:
                            traceback_lines.append(line)
                            if len(traceback_lines) >= 35:
                                latest_exception = finish_traceback(traceback_lines)
                                traceback_lines = None
                            continue

                    if match and match.group("level").upper() in {"ERROR", "CRITICAL"}:
                        latest_error = match.group("message").strip()[:300]
                    elif line.startswith("START FAILURE "):
                        latest_error = line.partition("|")[-1].strip()[:300]
        except OSError:
            return "Service output log is unavailable"

        if traceback_lines is not None:
            latest_exception = finish_traceback(traceback_lines)
        if latest_exception:
            return latest_exception
        if latest_error:
            return f"Service error: {latest_error}"
        return "No Python exception or service error found"

    def recover_active_apps(self):
        """Keep services alive across a watchdog restart and repair legacy PIDs."""
        active_apps = self.fetch_active_apps()
        if active_apps is None or active_apps.empty:
            return

        for _, app in active_apps.iterrows():
            app_name = self._name(app)
            app_uuid = self._uuid(app)
            stored_pid = self._value(app, "pid")
            process = self._find_service_process(stored_pid, app)
            if process is not None:
                actual_pid = process.pid
                self._set_app_pid(app, actual_pid)
                self._process_tree_snapshots[app_uuid] = self._format_process_tree(
                    actual_pid
                )
                if str(stored_pid) != str(actual_pid):
                    self.update_app_pid(app_uuid, app_name, actual_pid)
                    self._write_event(
                        "WARNING",
                        f"Recovered legacy process tree for App {app_name} | "
                        f"launcher PID {stored_pid} -> application PID {actual_pid} | "
                        f"tree: {self._format_process_tree(stored_pid)}",
                    )
                else:
                    self._write_event(
                        "INFO",
                        f"Watchdog restarted | {self._display_app_name(app_name)} "
                        f"is still running | PID {actual_pid}",
                    )
                if (
                    getattr(self, "_os_restart_pending", False)
                    and app_name.casefold() == "ccms"
                ):
                    self._clear_os_restart_pending()
                continue

            # Do not start a duplicate if the PID is alive but inaccessible or
            # its command line cannot yet be inspected. The next scan retries.
            if self._pid_exists(stored_pid):
                self._write_event(
                    "WARNING",
                    f"Could not verify active App {app_name} PID {stored_pid}; "
                    "keeping it active to avoid starting a duplicate service.",
                    bucket="system",
                )
                continue

            self.update_app_inactive(app_uuid, app_name)
            output = self._tail_service_log(app)
            crashed = output.startswith("Python exception:")
            if self._os_restart_status == "restarted":
                category = "automatic"
                detail = ""
            elif self._os_restart_status == "unchanged":
                category = "manual"
                detail = ""
            elif crashed:
                category = "crash"
                detail = output
            else:
                category = "unknown"
                detail = ""
            self._start_reasons[app_uuid] = {
                "category": category,
                "detail": detail,
            }

    def _record_app_exit(self, app, exit_code, observed_after_restart=False):
        app_name = self._name(app)
        app_uuid = self._uuid(app)
        output = self._tail_service_log(app)
        has_exception = output.startswith("Python exception:")
        if has_exception:
            category = "crash"
            detail = output
        elif exit_code == 0:
            category = "automatic"
            detail = "Process exited normally (exit code 0)"
        elif exit_code not in (None, 0) and not observed_after_restart:
            category = "watchdog_detected_exit"
            detail = ""
        else:
            category = "unknown"
            detail = "Process is no longer running; stop cause is unknown"

        self.update_app_inactive(app_uuid, app_name)
        self._start_reasons[app_uuid] = {"category": category, "detail": detail}
        self._processes.pop(app_uuid, None)
        self._process_tree_snapshots.pop(app_uuid, None)

    def _prepare_manual_restart(self, app):
        """Treat an inactive DB row with a still-running PID as a restart request."""
        app_uuid = self._uuid(app)
        if app_uuid in self._start_reasons:
            return True

        stored_pid = self._value(app, "pid")
        tracked_process = self._processes.get(app_uuid)
        tracked_is_running = (
            tracked_process is not None and tracked_process.poll() is None
        )
        service_process = self._find_service_process(stored_pid, app)
        if service_process is None:
            if self._pid_exists(stored_pid) and not tracked_is_running:
                self._write_event(
                    "ERROR",
                    f"Cannot safely restart {self._display_app_name(self._name(app))} "
                    f"manually: PID {stored_pid} does not match the configured service",
                    bucket="system",
                )
                return False
            if tracked_process is None and not tracked_is_running:
                if self._os_restart_status == "restarted":
                    self._start_reasons[app_uuid] = {
                        "category": "automatic",
                        "detail": "",
                    }
                elif (
                    stored_pid not in (None, "", 0, "0")
                    and self._value(app, "last_exec_time") is not None
                ):
                    self._start_reasons[app_uuid] = {
                        "category": "manual",
                        "detail": "",
                    }
                return True

        # Use the tracked launcher when available so its Python child is also
        # stopped. A recovered service may only have its persisted app PID.
        stop_pid = (
            tracked_process.pid
            if tracked_is_running
            else stored_pid
        )
        self._terminate_process_tree(stop_pid, app)

        if tracked_process is not None:
            try:
                tracked_process.wait(timeout=1)
            except (subprocess.TimeoutExpired, OSError):
                pass

        if (
            tracked_process is not None
            and tracked_is_running
            and tracked_process.poll() is None
        ) or self._find_service_process(stored_pid, app) is not None:
            self._write_event(
                "ERROR",
                f"Could not complete manual restart: {self._display_app_name(self._name(app))} "
                "is still running",
                bucket="system",
            )
            return False

        self._processes.pop(app_uuid, None)
        self._process_tree_snapshots.pop(app_uuid, None)
        self._start_reasons[app_uuid] = {
            "category": "manual",
            "detail": "Manual restart requested (Watchdog state set to inactive)",
        }
        return True

    def _monitor_app(self, app):
        app_uuid = self._uuid(app)
        stored_pid = self._value(app, "pid")
        process = self._find_service_process(stored_pid, app)
        if process is not None:
            if str(process.pid) != str(stored_pid):
                self._set_app_pid(app, process.pid)
                self.update_app_pid(app_uuid, self._name(app), process.pid)
                self._write_event(
                    "WARNING",
                    f"Updated App {self._name(app)} PID from launcher {stored_pid} "
                    f"to Python PID {process.pid}",
                )
            tree = self._format_process_tree(process.pid)
            previous_tree = self._process_tree_snapshots.get(app_uuid)
            if previous_tree is not None and previous_tree != tree:
                self._write_event(
                    "INFO",
                    f"App process tree changed | {self._name(app)} | "
                    f"root PID {process.pid} | process tree: {tree}",
                )
            self._process_tree_snapshots[app_uuid] = tree
            return True

        tracked_process = self._processes.get(app_uuid)
        exit_code = tracked_process.poll() if tracked_process is not None else None
        if tracked_process is not None and exit_code is None:
            try:
                exit_code = tracked_process.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                pass
        if self._pid_exists(stored_pid):
            self._write_event(
                "WARNING",
                f"Could not verify App {self._name(app)} PID {stored_pid}; "
                "leaving it active and retrying process inspection.",
                bucket="system",
            )
            return True

        self._record_app_exit(app, exit_code)
        return False

    def _terminate_process_tree(self, pid, app):
        """Stop descendants before their service process and force-kill stragglers."""
        try:
            root = psutil.Process(int(pid))
            processes = [*reversed(root.children(recursive=True)), root]
        except (TypeError, ValueError, psutil.NoSuchProcess):
            return []
        except psutil.AccessDenied as exc:
            self._write_event(
                "ERROR",
                f"Cannot inspect App {self._name(app)} process tree at PID {pid}: {exc}",
                bucket="system",
            )
            return []

        pids = [process.pid for process in processes]
        for process in processes:
            try:
                process.terminate()
            except (psutil.NoSuchProcess, psutil.ZombieProcess):
                pass
            except psutil.AccessDenied as exc:
                self._write_event(
                    "ERROR",
                    f"Cannot terminate App {self._name(app)} PID {process.pid}: {exc}",
                    bucket="system",
                )

        _, alive = psutil.wait_procs(processes, timeout=3)
        for process in alive:
            try:
                process.kill()
            except (psutil.NoSuchProcess, psutil.ZombieProcess):
                pass
            except psutil.AccessDenied as exc:
                self._write_event(
                    "ERROR",
                    f"Cannot kill App {self._name(app)} PID {process.pid}: {exc}",
                    bucket="system",
                )
        if alive:
            psutil.wait_procs(alive, timeout=3)
        return pids

    def _stop_app(self, app):
        app_name = self._name(app)
        app_uuid = self._uuid(app)
        pid = self._value(app, "pid")
        tree = self._format_process_tree(pid)
        self._write_event(
            "INFO",
            f"Stopping deleted App {app_name} | service PID {pid} | "
            "stop reason: service is_delete=1 in Watchdog table | "
            f"process tree: {tree}",
        )
        if (
            app_uuid not in self._processes
            and self._pid_exists(pid)
            and self._find_service_process(pid, app) is None
        ):
            self._write_event(
                "ERROR",
                f"Refusing to stop App {app_name}: PID {pid} is alive but its "
                "Python command does not match the configured service.",
                bucket="system",
            )
            self.update_app_inactive(app_uuid, app_name)
            self._process_tree_snapshots.pop(app_uuid, None)
            return
        stopped_pids = self._terminate_process_tree(pid, app)
        self.update_app_inactive(app_uuid, app_name)
        self._processes.pop(app_uuid, None)
        self._process_tree_snapshots.pop(app_uuid, None)
        self._write_event(
            "INFO",
            f"Stopped App {app_name} | PIDs {stopped_pids or [pid]} | "
            "stop reason: service is_delete=1 in Watchdog table",
        )

    def schedule_app_once(self):
        """Run one scheduler pass; exposed separately to keep lifecycle testable."""
        inactive_apps, active_apps = self.fetch_app()
        for _, app in inactive_apps.iterrows():
            if self._prepare_manual_restart(app):
                self.run_app(app)

        for _, app in active_apps.iterrows():
            if bool(int(self._value(app, "is_delete", 0) or 0)):
                self._stop_app(app)
            else:
                self._monitor_app(app)

    def schedule_app(self):
        """Continuously start inactive services and restart services that exit."""
        while True:
            try:
                self.schedule_app_once()
            except Exception:
                self._write_event(
                    "ERROR",
                    f"Schedule app failed\n{self._exception_details()}",
                    bucket="system",
                )
            time.sleep(1)


if __name__ == "__main__":
    manager = appManager()
    if manager.initialized:
        manager.schedule_app()
    else:
        sys.exit(1)
