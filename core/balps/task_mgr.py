from datetime import datetime
import subprocess  # noqa: S404
import time
import threading
from sqlalchemy import text
import pandas as pd
import psutil
import re
import json
import uuid
from io import StringIO
import os
import sys
import shlex

"""
Task Manager
  Manage the operation and monitoring of multiple tasks
  Tasks are independently flow control programs, such as serial algorithms and device data monitoring.
"""


class TaskManager:
    def __init__(self, host, force_replace_duplicate_task=False):
        from .mssql_mgr import mssql_api
        from .influxdb_mgr import influxdb_api
        from .log_mgr import logging_api

        """
        Initialize db connection and task manager setting

        Args:
            None

        Returns:
            None

        Example:
            >>> task_obj = TaskManager()
        """
        if isinstance(force_replace_duplicate_task, str):
            force_replace_duplicate_task = (
                force_replace_duplicate_task.strip().lower()
                in {"1", "true", "yes", "on"}
            )
        self.force_replace_duplicate_task = bool(force_replace_duplicate_task)
        self._task_lifecycle_lock = threading.RLock()
        try:
            self.logger = logging_api(filename=os.path.join("logs", f"{os.path.splitext(os.path.basename(sys.argv[0]))[0]}"), backup_count=7)
            self.logging = self.logger.get_logger()  # Create influxdb and mssql object
            self.ip = host
            self.mssql_obj = mssql_api()
            self.influxdb_obj = influxdb_api()
            self.mssql_obj.create_db_connect_pd()
            self.influxdb_obj.create_connect()
            self.ttl_unit = 1  # unit second
            # Clear all tasks
            self.mssql_obj.clear_task_table(is_all_clear=True)
            self.mssql_obj.delete_rack_status(self.mssql_obj, is_all_clear=True)
        except Exception:
            self.logging.error(f"Task manager initialization failed\n{self.logger.get_slim_error_log()}")

    def fetch_active_tasks(self):
        """
        Get a list of running tasks

        Args:
            None

        Returns:
            None

        Example:
            >>> task_obj = TaskManager()
            >>> task_obj.fetch_tasks()
        """
        try:
            query = """SELECT * FROM task WHERE is_delete = 0 AND active = 1"""
            task_list = self.mssql_obj.query_db_pd(query)
            if task_list is None:
                task_list = pd.DataFrame()
            return task_list
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"fetch_tasks failed\n{self.logger.get_slim_error_log()}", "system")
            return pd.DataFrame()

    def fetch_inactive_tasks(self):
        """
        Get a list of non running tasks

        Args:
            None

        Returns:
            None

        Example:
            >>> task_obj = TaskManager()
            >>> task_obj.fetch_inactive_tasks()
        """
        try:
            query = """SELECT * FROM task WHERE is_delete = 0 AND active = 0"""
            task_list = self.mssql_obj.query_db_pd(query)
            if task_list is None:
                task_list = pd.DataFrame()
            return task_list
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"fetch_inactive_tasks failed\n{self.logger.get_slim_error_log()}", "system")
            return pd.DataFrame()

    def fetch_active_delete_tasks(self):
        """
        Get a list of currently running tasks that are marked for deletion

        Args:
            None

        Returns:
            None

        Example:
            >>> task_obj = TaskManager()
            >>> task_obj.fetch_active_delete_tasks()
        """
        try:
            query = """SELECT * FROM task WHERE is_delete = 1 AND active = 1"""
            task_list = self.mssql_obj.query_db_pd(query)
            if task_list is None:
                task_list = pd.DataFrame()
            return task_list
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"fetch_active_delete_tasks failed\n{self.logger.get_slim_error_log()}", "system")
            return pd.DataFrame()

    def run_task(self, task):
        """Run a task while holding the lifecycle lock."""
        with self._task_lifecycle_lock:
            self._run_task_locked(task)

    def _run_task_locked(self, task):
        """
        Run tasks for list

        Args:
            task: Task info

        Returns:
            None

        Example:
            >>> task_obj = TaskManager()
            >>> task_obj.run_task(task)
        """
        try:
            if (
                getattr(self, "force_replace_duplicate_task", False)
                and not self._is_task_startable(task)
            ):
                self.logging.info(
                    f"Skip deleted or already active Task [{task['task_name']}]"
                )
                return

            args = shlex.split(
                task["launch_command"],
                posix=False,
            )

            # Add FlowControl.py path.
            args[0] = os.path.join(
                "core",
                "fc",
                args[0],
            )

            # Add FlowControl.json path.
            cfg_index = args.index("-cfg") + 1
            args[cfg_index] = os.path.join(
                "core",
                "fc",
                args[cfg_index],
            )

            # Build command.
            cmd = [sys.executable] + args

            # Execute Task
            process = subprocess.Popen(cmd)

            # Python process PID
            pid = process.pid

            last_exec_time = datetime.now()
            task_uuid = task["task_uuid"]
            task_name = task["task_name"]
            sh_id = task["sh_id"]

            # Update the Task Status to Active
            self.update_task_active(
                task_uuid,
                task_name,
                pid,
                last_exec_time,
            )

            self.influxdb_obj.write_log_influxdb(
                "INFO",
                f"Run Task [R{sh_id}] [{task_name.rstrip()}] | PID {pid}",
                task_name,
            )

            self.logging.info(
                f"Run Task [R{sh_id}] [{task_name.rstrip()}] | PID {pid}"
            )

        except Exception:
            self.influxdb_obj.write_log_influxdb(
                "ERROR",
                f"run_task failed [R{sh_id}] [{task['task_name']}]\n"
                f"{self.logger.get_slim_error_log()}",
                "system",
            )

    def _is_task_startable(self, task):
        """Recheck a queued Task before launching its process.

        A TaskManager scan can fetch an inactive row just before W2002 marks
        that row for deletion.  Rechecking here prevents that stale snapshot
        from launching the old task after replacement has started.
        """
        task_uuid = str(task.get("task_uuid", "")).strip()
        if not task_uuid:
            return False

        escaped_uuid = task_uuid.replace("'", "''")
        query = f"""
            SELECT is_delete, active
            FROM [BALPS].[dbo].[Task]
            WHERE task_uuid = '{escaped_uuid}'
        """  # noqa: S608
        result = self.mssql_obj.query_db_pd(query)
        if result is None or result.empty:
            return False

        row = result.iloc[0]
        try:
            return int(row.get("is_delete", 1)) == 0 and int(row.get("active", 1)) == 0
        except (TypeError, ValueError):
            return False

    # def run_task(self, task):
    #     """
    #     Run tasks for list

    #     Args:
    #         task: Task info

    #     Returns:
    #         None

    #     Example:
    #         >>> task_obj = TaskManager()
    #         >>> task_obj.run_task(task)
    #     """
    #     try:
    #         # Add File Path
    #         fc_path = r"core\\fc"
    #         new_arg = re.sub(r"(\w+\.py)", fc_path + r"\\\1", re.sub(r"(\w+\.json)", fc_path + r"\\\1", task["launch_command"]))
    #         # Execute Task
    #         process = subprocess.Popen(f"python {new_arg}", shell=True)  # noqa: S602
    #         pid = process.pid
    #         last_exec_time = datetime.now()
    #         task_uuid = task["task_uuid"]
    #         task_name = task["task_name"]
    #         # Update the Task Status to Active
    #         self.update_task_active(task_uuid, task_name, pid, last_exec_time)
    #         self.influxdb_obj.write_log_influxdb("INFO", f"Run Task {task['task_name'].rstrip()} | {pid} | {last_exec_time}", task_name)
    #         self.logging.info(f"Run Task {task['task_name'].rstrip()} | {pid} | {last_exec_time}")
    #         # time.sleep(0.5)
    #     except Exception:
    #         self.influxdb_obj.write_log_influxdb("ERROR", f"run_task failed [{task['task_name']}]\n{self.logger.get_slim_error_log()}", "system")

    def check_task_ready(self, left_sbid, right_sbid, check_interval=0.1, max_attempts=1000):
        """
        Check task ready

        Args:
            left_sbid: Left SerialBoardID
            right_sbid: Right SerialBoardID
            check_interval: Check startup status interval
            max_attempts: Maximum number of attempts

        Returns:
            None

        Example:
            >>> client = xml_socket_api("127.0.0.1", 12345)
            >>> client.check_task_ready(left_sbid, right_sbid)
        """
        try:
            query = f"""
                    SELECT COUNT(*) 
                    FROM [dbo].[Task] 
                    WHERE [pid] > 0 
                    AND [task_name] IN ('{left_sbid}', '{right_sbid}')
                    AND [is_delete] = 0
                    """  # noqa: S608
            attempts = 0
            while attempts < max_attempts:
                result = self.mssql_obj.query_db_pd(query)
                # Check If the Left and Right SerialBoard of the StoreHouse are Ready for the Task
                if not result.empty and result.iloc[0, 0] == 2:
                    return True
                attempts += 1
                time.sleep(check_interval)
            return False
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"check_task_ready failed\n{self.logger.get_slim_error_log()}", "system")

    def update_task_step(self, left_sbid, right_sbid, sb_step, task_step):
        """
        Update task step

        Args:
            left_sbid: Left SerialBoardID
            right_sbid: Right SerialBoardID
            sb_step: Pallet Step XML
            task_step: Changed Charging Step

        Returns:
            None

        Example:
            >>> client = xml_socket_api("127.0.0.1", 12345)
            >>> client.update_task_step(left_sbid, right_sbid, sb_step, task_step)
        """
        try:
            sql_cmd = text("""
                UPDATE task
                SET task_step = :task_step, step_info = :sb_step, last_exec_time = CURRENT_TIMESTAMP
                WHERE is_delete = '0' AND task_name = :sbid
            """)
            left_params = {"task_step": task_step, "sb_step": sb_step, "sbid": left_sbid}
            right_params = {"task_step": task_step, "sb_step": sb_step, "sbid": right_sbid}
            self.mssql_obj.update_db_pd(sql_cmd, left_params)
            self.mssql_obj.update_db_pd(sql_cmd, right_params)
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"update_task_step failed\n{self.logger.get_slim_error_log()}", "system")

    def check_task_exists(self, left_sbid, right_sbid, shid):
        """
        Check if a task exists

        Args:
            left_sbid: Left SerialBoardID
            right_sbid: Right SerialBoardID
            shid: StoreHouseID

        Returns:
            bool: True if either task already exists; otherwise, False.

        Example:
            >>> client = xml_socket_api("127.0.0.1", 12345)
            >>> client.check_task_exists(left_sbid, right_sbid, shid)
        """
        try:
            existing_sbids = self.get_existing_task_names(
                [left_sbid, right_sbid]
            )

            # Either left_sbid or right_sbid already exists.
            if existing_sbids:
                existing_sbid_log = " | ".join(
                    f"'{sbid}'" for sbid in existing_sbids
                )

                self.influxdb_obj.write_log_influxdb(
                    "WARNING",
                    f"Task already exists | {existing_sbid_log}",
                    "system",
                )

            return bool(existing_sbids)
        except Exception as ex:
            self.influxdb_obj.write_log_influxdb("ERROR", f"check_task_exists failed\n{self.logger.get_slim_error_log()}", shid)
            raise ex

    @staticmethod
    def _task_names_sql(task_names):
        """Build a quoted SQL IN-list from normalized Task names."""
        normalized_names = []
        for task_name in task_names:
            value = str(task_name).strip()
            if value and value not in normalized_names:
                normalized_names.append(value)
        return normalized_names, ", ".join(
            "'" + value.replace("'", "''") + "'"
            for value in normalized_names
        )

    def get_existing_task_names(self, task_names):
        """Return active (not deleted) Task names matching the input list."""
        normalized_names, names_sql = self._task_names_sql(task_names)
        if not normalized_names:
            return []

        query = f"""
            SELECT DISTINCT task_name
            FROM [BALPS].[dbo].[Task]
            WHERE is_delete = 0
              AND task_name IN ({names_sql})
        """  # noqa: S608
        result_df = self.mssql_obj.query_db_pd(query)
        if result_df is None or result_df.empty or "task_name" not in result_df:
            return []

        existing_names = {
            str(task_name).strip()
            for task_name in result_df["task_name"].tolist()
        }
        return [
            task_name
            for task_name in normalized_names
            if task_name in existing_names
        ]

    @staticmethod
    def _is_process_running_silently(pid):
        """Check a Task PID without logging expected process-exit errors."""
        try:
            if pid is None or pd.isna(pid):
                return False
        except (TypeError, ValueError):
            return False

        try:
            pid_value = int(pid)
        except (TypeError, ValueError, OverflowError):
            return False

        if pid_value <= 0:
            return False

        try:
            process = psutil.Process(pid_value)
            return (
                process.is_running()
                and process.status() != psutil.STATUS_ZOMBIE
            )
        except psutil.AccessDenied:
            # Treat an inaccessible process as alive. Starting a replacement
            # while its socket/child process may still exist is unsafe.
            return True
        except (psutil.NoSuchProcess, psutil.ZombieProcess):
            return False

    def _get_duplicate_task_states(self, task_names_sql):
        """Read DB state and PID for every historical row with these names."""
        query = f"""
            SELECT task_uuid, task_name, pid, active, is_delete
            FROM [BALPS].[dbo].[Task]
            WHERE task_name IN ({task_names_sql})
        """  # noqa: S608
        return self.mssql_obj.query_db_pd(query)

    @staticmethod
    def _kill_task_process_tree(pid, task_name):
        """Force-kill a FlowControl process and its descendants without waiting."""
        try:
            pid_value = int(pid)
        except (TypeError, ValueError, OverflowError):
            return False
        if pid_value <= 0:
            return False

        try:
            parent = psutil.Process(pid_value)
            command = parent.cmdline()
        except (psutil.NoSuchProcess, psutil.ZombieProcess):
            return True
        except psutil.AccessDenied:
            return False

        # Avoid killing an unrelated process if a stale Task PID has been reused.
        try:
            sbid_index = next(
                index
                for index, argument in enumerate(command)
                if argument in {"-sbid", "--serialboard_id"}
            )
        except StopIteration:
            # The database PID is stale or has been reused by another process.
            return True
        if (
            sbid_index + 1 >= len(command)
            or str(command[sbid_index + 1]).strip() != str(task_name).strip()
        ):
            return True

        try:
            children = parent.children(recursive=True)
        except (psutil.NoSuchProcess, psutil.ZombieProcess):
            children = []
        except psutil.AccessDenied:
            return False

        # Kill descendants first so they cannot outlive the FlowControl task.
        for process in [*reversed(children), parent]:
            try:
                process.kill()
            except (psutil.NoSuchProcess, psutil.ZombieProcess):
                continue
            except psutil.AccessDenied:
                return False
        return True

    def replace_duplicate_tasks(self, task_names, wait_timeout=10.0):
        """Mark duplicate Tasks deleted, then immediately kill their processes."""
        with self._task_lifecycle_lock:
            return self._replace_duplicate_tasks_locked(task_names)

    def _replace_duplicate_tasks_locked(self, task_names):
        normalized_names, names_sql = self._task_names_sql(task_names)
        if not normalized_names:
            return True

        existing_names = self.get_existing_task_names(normalized_names)
        if not existing_names:
            return True

        task_states = self._get_duplicate_task_states(names_sql)
        if task_states is None:
            self.influxdb_obj.write_log_influxdb(
                "ERROR",
                f"Unable to read duplicate Tasks before replacement [{', '.join(existing_names)}]",
                "system",
            )
            return False

        existing_name_set = set(existing_names)
        process_rows = []
        if not task_states.empty:
            for row in task_states.to_dict(orient="records"):
                if str(row.get("task_name", "")).strip() not in existing_name_set:
                    continue
                try:
                    is_deleted = int(row.get("is_delete", 1)) == 1
                except (TypeError, ValueError):
                    is_deleted = True
                try:
                    is_active = int(row.get("active", 0)) == 1
                except (TypeError, ValueError):
                    is_active = True
                if not is_deleted or is_active:
                    process_rows.append(row)

        # delete_task commits each update. Verify is_delete in the database
        # before issuing any process kill.
        for task_name in existing_names:
            self.delete_task(task_name)

        confirmed_states = self._get_duplicate_task_states(names_sql)
        if confirmed_states is None:
            self.influxdb_obj.write_log_influxdb(
                "ERROR",
                f"Unable to verify duplicate Task deletion [{', '.join(existing_names)}]",
                "system",
            )
            return False

        if not confirmed_states.empty:
            for row in confirmed_states.to_dict(orient="records"):
                if str(row.get("task_name", "")).strip() not in existing_name_set:
                    continue
                try:
                    is_deleted = int(row.get("is_delete", 0)) == 1
                except (TypeError, ValueError):
                    is_deleted = False
                if not is_deleted:
                    self.influxdb_obj.write_log_influxdb(
                        "ERROR",
                        f"Duplicate Task was not marked is_delete=1 [{row.get('task_name', '')}]",
                        "system",
                    )
                    return False

        killed_pids = set()
        for row in process_rows:
            task_name = str(row.get("task_name", "")).strip()
            pid = row.get("pid")
            try:
                is_active = int(row.get("active", 0)) == 1
            except (TypeError, ValueError):
                is_active = True

            try:
                pid_value = int(pid)
            except (TypeError, ValueError, OverflowError):
                pid_value = 0
            if pid is None or pd.isna(pid) or pid_value <= 0:
                if is_active:
                    self.influxdb_obj.write_log_influxdb(
                        "ERROR",
                        f"Cannot kill active duplicate Task without a valid PID [{task_name}]",
                        "system",
                    )
                    return False
                continue

            if pid_value not in killed_pids:
                if not self._kill_task_process_tree(pid_value, task_name):
                    self.influxdb_obj.write_log_influxdb(
                        "ERROR",
                        f"Failed to kill duplicate Task process [{task_name}] | PID {pid_value}",
                        "system",
                    )
                    return False
                killed_pids.add(pid_value)

            task_uuid = row.get("task_uuid")
            if task_uuid:
                self.update_task_inactive(task_uuid, task_name)

        self.influxdb_obj.write_log_influxdb(
            "INFO",
            f"Duplicate Tasks marked deleted and killed [{', '.join(existing_names)}]",
            "system",
        )
        return True

    def create_task(self, left_pallet, right_pallet, left_sbid, right_sbid, shid, left_pbid, right_pbid):
        """
        Create new task

        Args:
            left_sbid: Left SerialBoardID
            right_sbid: Right SerialBoardID
            shid: StoreHouseID

        Returns:
            None

        Example:
            >>> client = xml_socket_api("127.0.0.1", 12345)
            >>> client.create_task(left_sbid, right_sbid, shid)
        """
        try:
            
            l_pb_port = int(left_pbid[4:7])
            r_pb_port = int(right_pbid[4:7])

            json_data = json.dumps(
                [
                    {
                        "datetime": datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f"),
                        "sh_id": shid,
                        "task_name": left_sbid,
                        "task_uuid": str(uuid.uuid4()).replace("-", "").upper(),
                        "description": f"measurement serialboard {left_sbid}",
                        "launch_command": f"FlowControl.py -cfg FlowControl.json -shid {shid} -sbid {left_sbid} -pbid {left_pbid} -ep {20000 + l_pb_port} -sip {self.ip}",
                        "pid": 0,
                        "ttl": 11400,
                        "pallet_info": left_pallet,
                        "task_step": 0,
                        "active": 0,
                        "is_delete": 0,
                    },
                    {
                        "datetime": datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f"),
                        "sh_id": shid,
                        "task_name": right_sbid,
                        "task_uuid": str(uuid.uuid4()).replace("-", "").upper(),
                        "description": f"measurement serialboard {right_sbid}",
                        "launch_command": f"FlowControl.py -cfg FlowControl.json -shid {shid} -sbid {right_sbid} -pbid {right_pbid} -ep {20000 + r_pb_port} -sip {self.ip}",
                        "pid": 0,
                        "ttl": 11400,
                        "pallet_info": right_pallet,
                        "task_step": 0,
                        "active": 0,
                        "is_delete": 0,
                    },
                ],
                indent=4,
            )

            self.mssql_obj.write_db_pd(pd.read_json(StringIO(json_data)), "Task")
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"create_task failed\n{self.logger.get_slim_error_log()}", "system")

    def delete_task(self, sb_id):
        """
        Delete task

        Args:
            sbid_list: StoreHouseID corresponding to the left and right SerialBoardID

        Returns:
            None

        Example:
            >>> client = xml_socket_api("127.0.0.1", 12345)
            >>> client.update_task_step(sbid_list)
        """
        try:
            sql_cmd = text("""
                UPDATE task
                SET is_delete = :is_delete
                WHERE is_delete = :not_deleted AND task_name = :task_name;
            """)
            self.mssql_obj.update_db_pd(
                sql_cmd,
                {
                    "is_delete": 1,
                    "not_deleted": 0,
                    "task_name": sb_id,
                },
            )
            self.influxdb_obj.write_log_influxdb("INFO", f"Delete Task {sb_id}", sb_id)
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"delete_task failed\n{self.logger.get_slim_error_log()}", sb_id)

    def update_task_active(self, task_uuid, task_name, pid, last_exec_time):
        """
        Update task state for pid, active and last execution time

        Args:
            task: Task info

        Returns:
            None

        Example:
            >>> task_obj = TaskManager()
            >>> task_obj.update_task(task)
        """
        try:
            sql_cmd = text("""
            UPDATE task
            SET pid = :pid, last_exec_time = :last_exec, active = :active
            WHERE task_uuid = :task_uuid
            """)
            var = {"pid": pid, "last_exec": last_exec_time, "active": 1, "task_uuid": task_uuid}
            self.mssql_obj.update_db_pd(sql_cmd, var)
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"Task [{task_name}]\n{self.logger.get_slim_error_log()}", "system")

    def update_task_inactive(self, task_uuid, task_name):
        """
        Update task state for inactive

        Args:
            uuid: Task uuid

        Returns:
            None

        Example:
            >>> task_obj = TaskManager()
            >>> task_obj.update_task(uuid)
        """
        try:
            sql_cmd = text("""
            UPDATE task
            SET active = :inactive
            WHERE task_uuid = :task_uuid
            """)
            var = {"inactive": 0, "task_uuid": task_uuid}
            self.mssql_obj.update_db_pd(sql_cmd, var)
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"Task [{task_name}]\n{self.logger.get_slim_error_log()}", "system")

    def is_process_running(self, pid, task_name):
        """
        Check if the process is running

        Args:
            pid: The process id of the running task
            task_name: Task Name

        Returns:
            Task process status

        Example:
            >>> task_obj = TaskManager()
            >>> task_obj.update_pid(task, pid)
        """
        try:
            p = psutil.Process(pid)
            return p.is_running() and p.status() != psutil.STATUS_ZOMBIE
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"is_process_running failed [{task_name}]\n{self.logger.get_slim_error_log()}", "system")
            return False

    def schedule_tasks(self):  # noqa: C901
        """
        Create a thread to run tasks in the inactive list and close the task list that meets the end conditions

        Args:
            None

        Returns:
            None

        Example:
            >>> task_obj = TaskManager()
            >>> task_obj.schedule_tasks()
        """
        while True:
            try:
                tasks = self.fetch_inactive_tasks()
                if tasks is not None and not tasks.empty:
                    for _, task in tasks.iterrows():
                        threading.Thread(target=self.run_task, args=(task,)).start()
                        time.sleep(0.1)
                tasks = self.fetch_active_tasks()
                if tasks is not None and not tasks.empty:
                    for _, task in tasks.iterrows():
                        try:
                            current_time = datetime.now()
                            elapsed_seconds = max(0, (current_time - task["last_exec_time"]).total_seconds())
                            # The task has exceeded its survival time
                            if elapsed_seconds / self.ttl_unit > task["ttl"]:
                                self.influxdb_obj.write_log_influxdb("INFO", f"Remove Task [{task['task_name']}]", task["task_name"])
                                self.logging.info(f"Remove Task [{task['task_name']}]")
                                # Check task alive task is running
                                if pd.notna(task["pid"]) and self.is_process_running(task["pid"], task["task_name"]):
                                    self.update_task_inactive(task["task_uuid"], task["task_name"])
                                    self.delete_task(task["task_name"])
                                    parent = psutil.Process(task["pid"])
                                    children = parent.children(recursive=True)
                                    # Terminate child process
                                    for child in children:
                                        if self.is_process_running(child.pid, task["task_name"]):
                                            child.terminate()
                                    parent.terminate()
                                    self.influxdb_obj.write_log_influxdb("INFO", f"killed {task['task_uuid']} | {task['task_name']}", "all")
                        except psutil.NoSuchProcess:
                            pass
                        except Exception:
                            self.influxdb_obj.write_log_influxdb("ERROR", f"schedule_tasks failed [{task['task_name']}]\n{self.logger.get_slim_error_log()}", task["task_name"])
                # Removed tasks should be ended directly
                tasks = self.fetch_active_delete_tasks()
                if tasks is not None and not tasks.empty:
                    for _, task in tasks.iterrows():
                        try:
                            self.influxdb_obj.write_log_influxdb("INFO", f"Remove Task [{task['task_name']} PID: {task["pid"]}]", task["task_name"])
                            self.logging.info(f"Remove Task [{task['task_name']} PID: {task["pid"]}]")
                            self.update_task_inactive(task["task_uuid"], task["task_name"])
                            parent = psutil.Process(task["pid"])

                            # FlowControl marks the Task for deletion and
                            # performs a graceful DB/client shutdown itself.
                            # Give it a short window to release InfluxDB's
                            # ApiClient before forcing process termination;
                            # otherwise ApiClient.__del__ can run during
                            # interpreter teardown and raise a NoneType error.
                            try:
                                parent.wait(timeout=1.0)
                                continue
                            except psutil.TimeoutExpired:
                                pass

                            children = parent.children(recursive=True)
                            # Terminate child process
                            for child in children:
                                if self.is_process_running(child.pid, task["task_name"]):
                                    child.terminate()
                            parent.terminate()
                        except Exception:
                            self.influxdb_obj.write_log_influxdb("ERROR", f"schedule_tasks failed [{task['task_name']}]\n{self.logger.get_slim_error_log()}", task["task_name"])
                        # Set the task as inactive
                # Scan frequency is 1 second
                time.sleep(1)
            except Exception:
                self.influxdb_obj.write_log_influxdb("ERROR", f"schedule_tasks failed [{task['task_name']}]\n{self.logger.get_slim_error_log()}", "system")
