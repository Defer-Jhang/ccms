"""Unit tests for watchdog process supervision."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import pandas as pd
import psutil

from core.main.watchdog import appManager


class AppManagerTest(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.manager = appManager.__new__(appManager)
        self.manager.base_dir = Path(self.temp_dir.name)
        self.manager.log_dir = self.manager.base_dir / "logs"
        self.manager.service_log_dir = self.manager.log_dir / "services"
        self.manager._processes = {}
        self.manager._start_reasons = {}
        self.manager._process_tree_snapshots = {}
        self.manager._os_restart_status = "unknown"
        self.manager.logging = Mock()
        self.manager.influxdb_obj = Mock()
        self.manager.mssql_obj = Mock()
        self.manager.update_app_active = Mock()
        self.manager.update_app_inactive = Mock()
        self.manager.update_app_pid = Mock()
        self.app = pd.Series(
            {
                "app_name": "ccms",
                "app_uuid": "ccms-uuid",
                "launch_command": r"python core\main\ccms.py",
                "pid": 12345,
                "is_delete": 0,
                "active": 1,
            }
        )

    def test_launch_uses_python_pid_and_writes_service_start_log(self):
        process = Mock(pid=54321)
        self.manager._format_process_tree = Mock(return_value="PID 54321 python.exe")
        self.manager._os_restart_pending = True
        self.manager._clear_os_restart_pending = Mock()

        with patch("core.main.watchdog.subprocess.Popen", return_value=process) as popen:
            started = self.manager.run_app(self.app, reason="configured start")

        self.assertIs(started, process)
        command = popen.call_args.args[0]
        self.assertEqual(command[0], sys.executable)
        self.assertIn("-u", command)
        self.assertNotIn("shell", popen.call_args.kwargs)
        self.assertEqual(popen.call_args.kwargs["cwd"], str(self.manager.base_dir))
        self.manager.update_app_active.assert_called_once()
        self.assertEqual(self.manager.update_app_active.call_args.args[2], 54321)
        self.assertIn("CCMS service started", str(self.manager.logging.info.call_args))
        self.manager._clear_os_restart_pending.assert_called_once()

        log_text = self.manager._app_log_path(self.app).read_text(encoding="utf-8")
        self.assertIn("SERVICE START", log_text)
        self.assertNotIn("start type:", log_text)
        self.assertNotIn("command:", log_text)

    def test_service_launch_bypasses_debugpy_createprocess_patch(self):
        winapi = getattr(subprocess, "_winapi", None)
        if winapi is None:
            self.skipTest("Win32 CreateProcess is only available on Windows")

        debugpy_create_process = Mock(name="debugpy_CreateProcess")
        native_create_process = Mock(name="native_CreateProcess")
        expected_process = Mock(pid=12345)

        def assert_native_create_process(*args, **kwargs):
            self.assertIs(winapi.CreateProcess, native_create_process)
            return expected_process

        with (
            patch.object(winapi, "CreateProcess", debugpy_create_process),
            patch.object(
                winapi,
                "original_CreateProcess",
                native_create_process,
                create=True,
            ),
            patch(
                "core.main.watchdog.subprocess.Popen",
                side_effect=assert_native_create_process,
            ),
        ):
            process = self.manager._popen_service([sys.executable, "ccms.py"])
            self.assertIs(winapi.CreateProcess, debugpy_create_process)

        self.assertIs(process, expected_process)

    def test_real_python_pid_and_crash_traceback_are_captured(self):
        script = self.manager.base_dir / "crash_service.py"
        script.write_text(
            "import time\n"
            "print('service started', flush=True)\n"
            "time.sleep(0.3)\n"
            "raise RuntimeError('captured test crash')\n",
            encoding="utf-8",
        )
        self.app["launch_command"] = "python crash_service.py"

        process = self.manager.run_app(self.app)

        self.assertIsNotNone(process)
        service_pid = self.manager.update_app_active.call_args.args[2]
        real_process = psutil.Process(service_pid)
        self.assertIn("python", real_process.name().lower())
        self.assertTrue(
            any("crash_service.py" in argument for argument in real_process.cmdline())
        )
        if sys.platform == "win32":
            self.assertNotEqual(service_pid, process.pid)
            self.assertEqual(real_process.ppid(), process.pid)
        else:
            self.assertEqual(service_pid, process.pid)
        self.assertEqual(process.wait(timeout=5), 1)

        self.assertFalse(self.manager._monitor_app(self.app))
        output = self.manager._app_log_path(self.app).read_text(encoding="utf-8")
        self.assertIn("RuntimeError: captured test crash", output)

    def test_watchdog_restarts_real_python_child_after_one_time_crash(self):
        script = self.manager.base_dir / "crash_once_service.py"
        script.write_text(
            "from pathlib import Path\n"
            "marker = Path('crash_once_service.done')\n"
            "if not marker.exists():\n"
            "    marker.write_text('done', encoding='utf-8')\n"
            "    raise RuntimeError('one-time watchdog integration crash')\n"
            "print('service recovered after one-time crash', flush=True)\n",
            encoding="utf-8",
        )
        self.app["launch_command"] = "python crash_once_service.py"

        first_process = self.manager.run_app(self.app)
        self.assertIsNotNone(first_process)
        self.assertEqual(first_process.wait(timeout=5), 1)
        self.assertFalse(self.manager._monitor_app(self.app))
        self.assertEqual(self.manager._start_reasons["ccms-uuid"]["category"], "crash")

        restarted_process = self.manager.run_app(self.app)
        self.assertIsNotNone(restarted_process)
        self.assertEqual(restarted_process.wait(timeout=5), 0)

        service_log = self.manager._app_log_path(self.app).read_text(encoding="utf-8")
        self.assertIn("one-time watchdog integration crash", service_log)
        self.assertIn("service recovered after one-time crash", service_log)
        self.assertIn(
            "CCMS crashed; Watchdog restarted it",
            str(self.manager.logging.info.call_args),
        )

    def test_ccms_startup_exception_reaches_parent_as_nonzero_exit(self):
        ccms_script = Path(__file__).with_name("ccms.py")

        result = subprocess.run(
            [sys.executable, str(ccms_script)],
            cwd=self.manager.base_dir,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("FileNotFoundError", result.stderr)
        ccms_log = self.manager.base_dir / "logs" / "ccms.log"
        self.assertIn("CCMS start failed", ccms_log.read_text(encoding="utf-8"))

    def test_launch_failure_is_recorded_and_left_for_retry(self):
        with patch(
            "core.main.watchdog.subprocess.Popen",
            side_effect=FileNotFoundError("interpreter unavailable"),
        ):
            process = self.manager.run_app(self.app)

        self.assertIsNone(process)
        self.manager.update_app_active.assert_not_called()
        self.assertEqual(
            self.manager._start_reasons["ccms-uuid"],
            {
                "category": "automatic",
                "detail": "Previous launch failed: FileNotFoundError: interpreter unavailable",
            },
        )
        self.manager.logging.error.assert_called()
        self.assertIn(
            "interpreter unavailable",
            str(self.manager.logging.error.call_args),
        )
        service_log = self.manager._app_log_path(self.app).read_text(encoding="utf-8")
        self.assertIn("START FAILURE", service_log)
        self.assertIn("interpreter unavailable", service_log)

    def test_crashed_python_logs_exit_code_and_recent_traceback(self):
        log_path = self.manager._app_log_path(self.app)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(
            "Traceback (most recent call last):\nRuntimeError: service failed\n",
            encoding="utf-8",
        )
        process = Mock()
        process.poll.return_value = 1
        self.manager._processes["ccms-uuid"] = process
        self.manager._find_service_process = Mock(return_value=None)
        self.manager._pid_exists = Mock(return_value=False)

        still_running = self.manager._monitor_app(self.app)

        self.assertFalse(still_running)
        self.manager.update_app_inactive.assert_called_once_with("ccms-uuid", "ccms")
        self.assertEqual(self.manager._start_reasons["ccms-uuid"]["category"], "crash")
        self.assertIn("RuntimeError: service failed", self.manager._start_reasons["ccms-uuid"]["detail"])
        self.manager.logging.error.assert_not_called()

    def test_normal_service_exit_is_classified_as_automatic_restart(self):
        self.manager._record_app_exit(self.app, 0)

        self.assertEqual(self.manager._start_reasons["ccms-uuid"]["category"], "automatic")
        self.assertEqual(
            self.manager._start_reasons["ccms-uuid"]["detail"],
            "Process exited normally (exit code 0)",
        )
        message = self.manager._start_event_message(
            self.app,
            123,
            123,
            self.manager._start_reasons["ccms-uuid"],
        )
        self.assertIn("Reason: Process exited normally (exit code 0)", message)

    def test_process_tree_log_is_limited_to_five_entries(self):
        root = Mock(pid=100)
        root.ppid.return_value = 99
        root.name.return_value = "python.exe"
        children = []
        for pid in range(101, 107):
            child = Mock(pid=pid)
            child.ppid.return_value = pid - 1
            child.name.return_value = "python.exe"
            children.append(child)
        root.children.return_value = children

        with patch("core.main.watchdog.psutil.Process", return_value=root):
            summary = self.manager._format_process_tree(100)

        self.assertIn("PID 100", summary)
        self.assertIn("PID 104", summary)
        self.assertNotIn("PID 105", summary)
        self.assertIn("2 more process(es) omitted", summary)

    def test_recent_service_output_is_limited_to_latest_concise_failure(self):
        log_path = self.manager._app_log_path(self.app)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        lines = [
            "==== SERVICE START 2026-11-22T09:00:00 | ccms | watchdog PID 10 ====",
            "Traceback (most recent call last):",
            "  File 'ccms.py', line 10, in run",
            "RuntimeError: old crash should not be included",
            "==== SERVICE START 2026-11-22T10:00:00 | ccms | watchdog PID 20 ====",
            *[
                f"2026-11-22 10:00:{index:02d}.000 INFO    CCS not Ready | 127.0.0.1 | 12345"
                for index in range(25)
            ],
            "2026-11-22 10:01:00.000 ERROR   Worker failed to connect",
            "Traceback (most recent call last):",
            "  File 'ccms.py', line 10, in run",
            "RuntimeError: CCS connection failed",
        ]
        log_path.write_text("\n".join(lines), encoding="utf-8")

        output = self.manager._tail_service_log(self.app)

        self.assertEqual(output, "Python exception: RuntimeError: CCS connection failed")
        self.assertNotIn("old crash", output)
        self.assertNotIn("CCS not Ready", output)

    def test_legacy_shell_pid_resolves_to_python_child(self):
        shell = Mock()
        shell.children.return_value = [Mock()]
        shell.pid = 100
        python_child = shell.children.return_value[0]
        python_child.pid = 200
        python_child.name.return_value = "python.exe"
        python_child.cmdline.return_value = [
            sys.executable,
            r"core\main\ccms.py",
        ]
        shell.name.return_value = "cmd.exe"
        shell.cmdline.return_value = ["cmd.exe", "/c", "python core\\main\\ccms.py"]

        with patch("core.main.watchdog.psutil.Process", return_value=shell):
            process = self.manager._find_service_process(100, self.app)

        self.assertIs(process, python_child)

    def test_watchdog_recovery_keeps_an_existing_service_running(self):
        python_process = Mock(pid=12345)
        self.manager.fetch_active_apps = Mock(return_value=pd.DataFrame([self.app]))
        self.manager._find_service_process = Mock(return_value=python_process)
        self.manager._format_process_tree = Mock(return_value="PID 12345 python.exe")

        self.manager.recover_active_apps()

        self.manager.update_app_inactive.assert_not_called()
        self.manager.update_app_pid.assert_not_called()
        self.manager.logging.info.assert_called()
        self.assertIn("Watchdog restarted", str(self.manager.logging.info.call_args))

    def test_watchdog_recovery_uses_latest_python_exception_as_restart_reason(self):
        log_path = self.manager._app_log_path(self.app)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(
            "==== SERVICE START 2026-11-22T10:00:00 | ccms | watchdog PID 20 ====\n"
            "Traceback (most recent call last):\n"
            "  File 'ccms.py', line 10, in run\n"
            "RuntimeError: CCS failed\n",
            encoding="utf-8",
        )
        self.manager.fetch_active_apps = Mock(return_value=pd.DataFrame([self.app]))
        self.manager._find_service_process = Mock(return_value=None)
        self.manager._pid_exists = Mock(return_value=False)

        self.manager.recover_active_apps()

        self.assertEqual(self.manager._start_reasons["ccms-uuid"]["category"], "crash")
        self.assertEqual(
            self.manager._start_reasons["ccms-uuid"]["detail"],
            "Python exception: RuntimeError: CCS failed",
        )
        self.manager.logging.error.assert_not_called()

    def test_inactive_row_with_live_service_is_a_manual_restart_request(self):
        inactive = self.app.copy()
        inactive["active"] = 0
        self.manager.fetch_app = Mock(
            return_value=(pd.DataFrame([inactive]), pd.DataFrame())
        )
        self.manager._find_service_process = Mock(
            side_effect=[Mock(pid=12345), None]
        )
        self.manager._terminate_process_tree = Mock(return_value=[12345])
        tracked_process = Mock()
        self.manager._processes["ccms-uuid"] = tracked_process
        self.manager.run_app = Mock()

        self.manager.schedule_app_once()

        terminate_args = self.manager._terminate_process_tree.call_args.args
        self.assertEqual(terminate_args[0], 12345)
        self.assertEqual(self.manager._name(terminate_args[1]), "ccms")
        tracked_process.wait.assert_called_once_with(timeout=1)
        self.manager.run_app.assert_called_once()
        self.assertEqual(self.manager._name(self.manager.run_app.call_args.args[0]), "ccms")
        self.assertEqual(self.manager._start_reasons["ccms-uuid"]["category"], "manual")

    def test_lifecycle_messages_use_the_three_restart_categories(self):
        crash = self.manager._start_event_message(
            self.app, 100, 100, {"category": "crash", "detail": "Python exception: RuntimeError"}
        )
        automatic = self.manager._start_event_message(
            self.app, 101, 101, {"category": "automatic", "detail": ""}
        )
        manual = self.manager._start_event_message(
            self.app, 102, 102, {"category": "manual", "detail": "Manual restart requested"}
        )

        self.assertIn("CCMS crashed; Watchdog restarted it", crash)
        self.assertIn("CCMS service restarted automatically", automatic)
        self.assertIn("CCMS service restarted manually", manual)
        self.assertIn("Reason: Python exception: RuntimeError", crash)
        self.assertNotIn("Reason:", automatic)
        self.assertNotIn("Reason:", manual)
        self.assertNotIn("Service log:", crash)

    def test_watchdog_startup_detects_os_restart_separately(self):
        self.manager.log_dir = self.manager.base_dir / "logs"

        with patch("core.main.watchdog.psutil.boot_time", return_value=1000):
            self.assertEqual(self.manager._detect_os_restart(), "unknown")
        with patch("core.main.watchdog.psutil.boot_time", return_value=1000):
            self.assertEqual(self.manager._detect_os_restart(), "unchanged")
        with patch("core.main.watchdog.psutil.boot_time", return_value=2000):
            self.assertEqual(self.manager._detect_os_restart(), "restarted")
        with patch("core.main.watchdog.psutil.boot_time", return_value=2000):
            self.assertEqual(self.manager._detect_os_restart(), "restarted")
        with patch("core.main.watchdog.psutil.boot_time", return_value=2000):
            self.manager._clear_os_restart_pending()
        with patch("core.main.watchdog.psutil.boot_time", return_value=2000):
            self.assertEqual(self.manager._detect_os_restart(), "unchanged")

    def test_recovery_log_identifies_watchdog_restart_vs_os_restart(self):
        self.manager.fetch_active_apps = Mock(return_value=pd.DataFrame([self.app]))
        self.manager._find_service_process = Mock(return_value=None)
        self.manager._pid_exists = Mock(return_value=False)

        self.manager._os_restart_status = "unchanged"
        self.manager.recover_active_apps()
        self.assertEqual(self.manager._start_reasons["ccms-uuid"]["category"], "manual")
        watchdog_recovery = self.manager._start_event_message(
            self.app,
            200,
            200,
            self.manager._start_reasons["ccms-uuid"],
        )

        self.manager._start_reasons.clear()
        self.manager._os_restart_status = "restarted"
        self.manager.recover_active_apps()
        os_recovery = self.manager._start_event_message(
            self.app,
            201,
            201,
            self.manager._start_reasons["ccms-uuid"],
        )

        self.assertEqual(
            self.manager._start_reasons["ccms-uuid"]["category"],
            "automatic",
        )
        self.assertIn("CCMS service restarted manually", watchdog_recovery)
        self.assertIn("CCMS service restarted automatically", os_recovery)
        self.assertNotIn("Reason:", watchdog_recovery)
        self.assertNotIn("Reason:", os_recovery)

    def test_inactive_row_with_stale_pid_uses_restart_context(self):
        inactive = self.app.copy()
        inactive["active"] = 0
        inactive["last_exec_time"] = "previous start"
        self.manager._os_restart_status = "unchanged"
        self.manager._find_service_process = Mock(return_value=None)
        self.manager._pid_exists = Mock(return_value=False)

        self.assertTrue(self.manager._prepare_manual_restart(inactive))

        self.assertEqual(
            self.manager._start_reasons["ccms-uuid"]["category"],
            "manual",
        )
        message = self.manager._start_event_message(
            inactive,
            201,
            201,
            self.manager._start_reasons["ccms-uuid"],
        )
        self.assertIn("CCMS service restarted manually", message)

        self.manager._start_reasons.clear()
        self.manager._os_restart_status = "restarted"
        self.assertTrue(self.manager._prepare_manual_restart(inactive))
        self.assertEqual(
            self.manager._start_reasons["ccms-uuid"]["category"],
            "automatic",
        )

    def test_fetch_app_includes_active_services_for_monitoring(self):
        rows = pd.DataFrame(
            [
                {"app_name": "inactive", "active": 0, "is_delete": 0},
                {"app_name": "active", "active": 1, "is_delete": 0},
                {"app_name": "deleted", "active": 1, "is_delete": 1},
            ]
        )
        self.manager.mssql_obj.query_db_pd.return_value = rows

        inactive, active = self.manager.fetch_app()

        self.assertEqual(inactive["app_name"].tolist(), ["inactive"])
        self.assertEqual(active["app_name"].tolist(), ["active", "deleted"])
        query = self.manager.mssql_obj.query_db_pd.call_args.args[0]
        self.assertIn("active = 1", query)

    def test_scheduler_monitors_active_services_and_stops_deleted_ones(self):
        inactive_row = self.app.copy()
        inactive_row["active"] = 0
        active_row = self.app.copy()
        deleted_row = self.app.copy()
        deleted_row["is_delete"] = 1
        inactive = pd.DataFrame([inactive_row])
        active = pd.DataFrame([active_row, deleted_row])
        self.manager.fetch_app = Mock(return_value=(inactive, active))
        self.manager.run_app = Mock()
        self.manager._find_service_process = Mock(return_value=None)
        self.manager._pid_exists = Mock(return_value=False)
        self.manager._monitor_app = Mock(return_value=False)
        self.manager._stop_app = Mock()

        self.manager.schedule_app_once()

        self.manager.run_app.assert_called_once()
        self.manager._monitor_app.assert_called_once()
        self.manager._stop_app.assert_called_once()

    def test_watchdog_detected_exit_without_traceback_is_relaunched(self):
        running_row = self.app.copy()
        stopped_row = self.app.copy()
        stopped_row["active"] = 0
        service_log = self.manager._app_log_path(self.app)
        service_log.parent.mkdir(parents=True, exist_ok=True)
        service_log.write_text(
            "==== SERVICE START 2026-11-22T10:00:00 | ccms | watchdog PID 20 ====\n"
            "2026-11-22 10:00:01.000 INFO    CCS not Ready | 127.0.0.1 | 12345\n",
            encoding="utf-8",
        )
        self.manager.fetch_app = Mock(
            side_effect=[
                (pd.DataFrame(), pd.DataFrame([running_row])),
                (pd.DataFrame([stopped_row]), pd.DataFrame()),
            ]
        )
        failed_process = Mock()
        failed_process.poll.return_value = 1
        self.manager._processes["ccms-uuid"] = failed_process
        self.manager._find_service_process = Mock(return_value=None)
        self.manager._pid_exists = Mock(return_value=False)
        self.manager._format_process_tree = Mock(return_value="PID 6789 python.exe")

        with patch(
            "core.main.watchdog.subprocess.Popen", return_value=Mock(pid=98765)
        ) as popen:
            self.manager.schedule_app_once()
            self.manager.schedule_app_once()

        popen.assert_called_once()
        self.assertEqual(self.manager.update_app_active.call_args.args[2], 98765)
        self.assertIn(
            "Watchdog detected CCMS stopped and restarted it",
            str(self.manager.logging.info.call_args),
        )
        self.assertNotIn("Reason:", str(self.manager.logging.info.call_args))

    def test_new_child_pid_is_logged_when_service_process_tree_changes(self):
        python_process = Mock(pid=12345)
        self.manager._find_service_process = Mock(return_value=python_process)
        self.manager._format_process_tree = Mock(
            side_effect=["PID 12345 python.exe", "PID 12345 python.exe -> PID 12346 worker.exe"]
        )

        self.assertTrue(self.manager._monitor_app(self.app))
        self.assertTrue(self.manager._monitor_app(self.app))

        self.manager.logging.info.assert_called()
        self.assertIn("PID 12346", str(self.manager.logging.info.call_args))

    def test_deleted_service_terminates_parent_and_children(self):
        child = Mock(pid=222)
        root = Mock(pid=111)
        root.children.return_value = [child]
        processes = [child, root]
        self.manager._processes["ccms-uuid"] = Mock()
        self.manager._format_process_tree = Mock(return_value="PID 111 -> PID 222")

        with (
            patch("core.main.watchdog.psutil.Process", return_value=root),
            patch("core.main.watchdog.psutil.wait_procs", return_value=(processes, [])),
        ):
            self.manager._stop_app(self.app)

        child.terminate.assert_called_once()
        root.terminate.assert_called_once()
        self.manager.update_app_inactive.assert_called_once_with("ccms-uuid", "ccms")
        self.assertIn("stop reason: service is_delete=1", str(self.manager.logging.info.call_args_list))


if __name__ == "__main__":
    unittest.main()
