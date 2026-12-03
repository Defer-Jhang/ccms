import pandas as pd
import json
import pytz

# User define code
import random
from datetime import datetime, timezone
import time
import struct
import os
import sys
import traceback

"""
Measurement Method
  Sensing device data
"""

tz = pytz.timezone("Asia/Taipei")
voltage = 0
temperature = 0
ChInSeries = 6


class HeartbeatTimeoutError(RuntimeError):
    """Raised when an MPD heartbeat timeout has closed a FlowControl Task."""


class meas_api:
    def __init__(
        self,
        vars,
        db_out,
        influxdb_obj,
        mssql_obj,
        sbid,
        shid,
        alarm_mssql_obj=None,
    ):
        sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        from balps.log_mgr import logging_api

        """
        Setting configuration and db connection

        Args:
            vars: Constant variable (FlowControl.json)
            db_out: Table name and column info (FlowControl.json)
            meas_map_obj: Measurement mapping table object
            influxdb_obj: Influx db object
            sbid: Serial board id

        Returns:
            None

        Example:
            >>> meas_obj = meas_api()
        """
        try:
            self.logger = logging_api(filename=os.path.join("logs", f"{os.path.splitext(os.path.basename(sys.argv[0]))[0]}"), backup_count=7)
            self.logging = self.logger.get_logger()  # Create influxdb and mssql object
            self.influxdb_obj = influxdb_obj
            self.mssql_obj = mssql_obj
            self.alarm_mssql_obj = alarm_mssql_obj
            # One UUID is generated for the lifetime of this FlowControl
            # Task. A new Task creates a new meas_api instance and therefore
            # receives a new UUID based on its SerialBoard and current UTC.
            from balps.mssql_mgr import generate_alarm_uuid

            self.alarm_uuid = generate_alarm_uuid(sbid)
            self.sbid = sbid
            self.shid = shid
            if not vars:
                with open("config.json") as json_file:
                    self.config_data = json.load(json_file)
                self.vars = self.config_data["meas"][0]["variable"]
                self.db_out = self.config_data["meas"][0]["db_out"]
            else:
                self.vars = vars
                self.db_out = db_out
            self.meas_map_obj = ""
            self.config_map = {}
            self.mode = "Init"
            self.step = 0
            self.last_heartbeat_timeout_time = time.time()
            self.last_heartbeat_sent_time = time.time()
            self.backup_data = ""
            self.serialboard_id = ""
            self.storehouse_id = ""
            self.mpd_heartbeat_timeout = self.vars["mpd_heartbeat_timeout"]
            self.mpd_end_time = self.vars.get("mpd_end_time", 5)
            self.last_time = time.time()
            self.end_step_started_at = None
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"Measurement method initialization failed {self.sbid}\n{self.logger.get_slim_error_log()}", self.sbid)

    @staticmethod
    def _alarm_text(value):
        """Convert a scalar AlarmMonitor value to a clean string."""
        if value is None:
            return ""
        try:
            if pd.isna(value):
                return ""
        except (TypeError, ValueError):
            pass
        return str(value).strip()

    @classmethod
    def _alarm_pipe(cls, values):
        """Join repeated AlarmData values without changing their order."""
        return "|".join(cls._alarm_text(value) for value in values)

    @classmethod
    def _alarm_first(cls, frame, column):
        if column not in frame.columns or frame.empty:
            return None
        return frame.iloc[0][column]

    @staticmethod
    def _alarm_int(value):
        try:
            if value is None or pd.isna(value):
                return None
            return int(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _alarm_float(value):
        try:
            if value is None or pd.isna(value):
                return None
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _alarm_datetime(value):
        if value is None:
            return None
        if isinstance(value, pd.Timestamp):
            value = value.to_pydatetime()
        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass
        if not isinstance(value, datetime):
            return value

        # SQL Server datetime2 has no timezone metadata.  Store a naive UTC
        # datetime so AlarmMonitor remains consistent across hosts.
        if value.tzinfo is None:
            value = tz.localize(value)
        return value.astimezone(timezone.utc).replace(tzinfo=None)

    @classmethod
    def build_alarm_monitor_record(cls, monitor_data):
        """Collapse the six AlarmData rows into one AlarmMonitor row.

        The fields that are indexed by position (QRCode, voltage,
        temperature, and cell error data) are joined with ``|``.  Values
        shared by every position are taken from the first row.  Wire voltage
        is read once from the first row because it describes five wire
        channels rather than six cell positions.
        """
        frame = monitor_data.copy() if isinstance(monitor_data, pd.DataFrame) else pd.DataFrame(monitor_data)
        if frame.empty:
            return None

        first = frame.iloc[0]
        wire_voltage_columns = [f"wire_voltage_{index}" for index in range(1, 6)]
        wire_voltage = cls._alarm_pipe(
            first.get(column) for column in wire_voltage_columns
        )

        return {
            "serialboard_id": cls._alarm_text(first.get("serialboard_id")),
            "storehouse_id": cls._alarm_int(first.get("storehouse_id")),
            "pallet_position": cls._alarm_text(first.get("pallet_position")),
            "alarm_datetime": cls._alarm_datetime(first.get("datetime")),
            "status": cls._alarm_int(first.get("status")),
            "position_id": cls._alarm_pipe(frame.get("position_id", [])),
            "qrcode": cls._alarm_pipe(frame.get("qrcode", [])),
            "return_code": cls._alarm_text(first.get("return_code")),
            "voltage": cls._alarm_pipe(frame.get("voltage", [])),
            "temperature": cls._alarm_pipe(frame.get("temperature", [])),
            "current": cls._alarm_float(first.get("current")),
            "protectboard_id": cls._alarm_text(first.get("protectboard_id")),
            "error_code": cls._alarm_pipe(frame.get("error_code", [])),
            "error_value": cls._alarm_pipe(frame.get("error_value", [])),
            "wire_voltage": wire_voltage,
            "wire_voltage_status": cls._alarm_pipe(
                frame.get("wire_voltage_status", [])
            ),
            "error_code_curr": cls._alarm_text(first.get("error_code_curr")),
            "error_value_curr": cls._alarm_float(first.get("error_value_curr")),
        }

    # def set_disconnect_times(self):
    #     self.disconnect_times = 20

    def set_configuration(self, meas_map_obj, mode):
        self.meas_map_obj = meas_map_obj
        self.mode = mode

        # The last recipe step is allowed a shorter disconnect grace period.
        # Start that period when the END request is accepted instead of using
        # the timestamp of an older heartbeat ACK (which could otherwise make
        # the task close too early or keep the normal 60-second timeout).
        if mode == "Check" and self._is_stop_step():
            self.last_heartbeat_timeout_time = time.time()
            self.end_step_started_at = self.last_heartbeat_timeout_time
        else:
            self.end_step_started_at = None

    @staticmethod
    def _task_info_value(task_info, key, default=None):
        """Read a scalar value from either TaskInfo or its test-double shape."""
        try:
            value = task_info.get(key)
        except (AttributeError, KeyError, RuntimeError):
            return default
        if isinstance(value, dict):
            value = value.get("0", default)
        return default if value is None else value

    def _is_stop_step(self):
        """Return whether the currently active step is the recipe's END step."""
        try:
            task_info = self.meas_map_obj
            if not task_info or not hasattr(task_info, "get"):
                return False
            current_step = self._task_info_value(task_info, "Step")
            stop_step = self._task_info_value(task_info, "StopStep")
            if current_step in (None, "") or stop_step in (None, ""):
                return False
            return int(current_step) == int(stop_step)
        except (TypeError, ValueError, RuntimeError):
            return False

    def _get_heartbeat_timeout(self):
        """Use the shorter configured timeout while processing the END step."""
        timeout = self.mpd_end_time if self._is_stop_step() else self.mpd_heartbeat_timeout
        try:
            return max(float(timeout), 0.0)
        except (TypeError, ValueError):
            fallback = 5 if self._is_stop_step() else 60
            return float(fallback)

    def _raise_if_heartbeat_timeout(self, conn_obj):
        """Close the Task when no MPD heartbeat ACK arrived in time."""
        current_time = time.time()
        heartbeat_timeout = self._get_heartbeat_timeout()
        elapsed = current_time - self.last_heartbeat_timeout_time
        if elapsed < heartbeat_timeout:
            return

        self.influxdb_obj.write_log_influxdb(
            "ERROR",
            f"CCMS Heartbeat Timeout "
            f"[{self.sbid}] [timeout={heartbeat_timeout}] [{elapsed}]",
            self.sbid,
        )
        self.logging.error(f"CCMS Heartbeat Timeout {self.sbid}")
        try:
            self.mssql_obj.clear_task_table(is_all_clear=False, sb_id=self.sbid)
        except Exception as error:
            # The socket/process must still leave the active state even if the
            # database operation fails; TaskManager can then finish cleanup.
            self.influxdb_obj.write_log_influxdb(
                "ERROR",
                f"Failed to clear timed-out Task [{self.sbid}]: {error}",
                self.sbid,
            )
        finally:
            # Do not add a fixed post-timeout sleep here.  The caller and
            # TaskManager can only close the Task promptly after the socket and
            # this process leave the active state.
            try:
                conn_obj.close()
            except OSError:
                pass
        raise HeartbeatTimeoutError("Connection Closed")

    def set_heartbeat_timeout(self):
        self.last_heartbeat_timeout_time = time.time()
        # self.influxdb_obj.write_log_influxdb("DEBUG", f"Set heartbeat timeout {time.time()}", self.sbid)

    def run_meas(self, conn_obj):  # noqa: C901
        """
        Running measurement method

        Args:
            conn_obj: Measurement device socket connection object

        Returns:
            res_result: Send back ack message
            meas_out_pd: Write measurement data back to the database

        Example:
            >>> meas_obj = meas_api()
            >>> meas_obj.run_meas(conn_obj)
        """
        try:
            current_time = time.time()
            if current_time - self.last_heartbeat_sent_time >= 5:
                tid = datetime.now().strftime("%Y%m%d%H%M%S%f")[:17]
                hb_data = {"Msg": {"0": "HeartbeatRequest"}, "Tid": {"0": tid}}
                hb_data = json.dumps(hb_data).encode("utf-8")
                conn_obj.settimeout(1)
                conn_obj.sendall(struct.pack(">I", len(hb_data)) + hb_data)
                # self.logging.info(f"CCMS heartbeat request {self.sbid} {tid}")
                self.influxdb_obj.write_log_influxdb("DEBUG", f"CCMS Heartbeat Request {self.sbid}", self.sbid)
                self.last_heartbeat_sent_time = current_time
            # if self.meas_map_obj:
            # Nothing to do
            # if self.mode == "Init":
            #     return None, None

            data = []
            T2Timer = time.time()
            T2Timer_s = round(T2Timer - 0.5)
            T2Timer_ms = int((round(T2Timer, 3) - T2Timer_s) * 1000)

            request = ""
            # Send config data to measurement device
            if self.mode == "Config":
                self.config_map = json.loads(self.meas_map_obj.get_config_map().to_json(orient="columns"))
                self.serialboard_id = self.config_map.get("SerialBoardID")["0"]
                self.protectboard_id = self.config_map.get("ProtectBoardID")["0"]
                self.storehouse_id = self.config_map.get("StoreHouseID")["0"]
                self.config_map.pop("StoreHouseID", None)
                self.config_map.pop("SerialBoardID", None)
                request = {
                    "Msg": {"0": "Config"},
                    "StoreHouseID": {"0": self.storehouse_id},
                    "SerialBoardID": {"0": self.serialboard_id},
                    "ProtectBoardID": {"0": self.protectboard_id},
                }
                request.update({
                    key: value
                    for key, value in self.config_map.items()
                    if key not in {"Msg", "StoreHouseID", "SerialBoardID", "ProtectBoardID"}
                })
                request["TimerT2ms"] = {"0": T2Timer_ms}
                request["TimerT2s"] = {"0": T2Timer_s}
                # request["SerialBoardID"] = {"0": f"{self.serialboard_id}"}
                request["Step"] = {"0": 0}
            # Send charging state check to measurement device
            elif self.mode == "Check":  
                task_info = self.meas_map_obj.get_task_info()
                self.step = int(task_info.get("Step"))
                request = {
                    "TimerT2ms": {"0": T2Timer_ms},
                    "TimerT2s": {"0": T2Timer_s},
                    "SerialBoardID": {"0": f"{self.serialboard_id}"},
                    "Msg": {"0": "Check"},
                    "Step": {"0": self.step},
                }
            # Send socket message
            if request != "":
                self.influxdb_obj.write_json_influxdb("INFO", "[ToMPD]\n" + self.influxdb_obj.reformat_json_horizontal(request), "request", self.sbid, f"SendMPD{self.mode}")
                send_data = json.dumps(request).encode("utf-8")
                conn_obj.settimeout(1)
                conn_obj.sendall(struct.pack(">I", len(send_data)) + send_data)
                if self.mode == "Config":
                    self.mode = "W2002_Config"
                elif self.mode == "Check":
                    self.mode = "W2003_SwitchStep"
                # self.logging.error(f"{send_data}")
                self.influxdb_obj.write_log_influxdb("INFO", f"[ToMPD] [{self.mode}_{self.step}] [R{self.shid}] [{self.sbid}]", self.sbid)

            data = b""
            try:
                conn_obj.settimeout(0.1)
                header = conn_obj.recv(4)
                if header != b"":
                    length = struct.unpack(">I", header)[0]
                    recv_data = conn_obj.recv(length)
                    length = length - len(recv_data)
                    data += recv_data
                    while length > 0:
                        recv_data = conn_obj.recv(length)
                        if not recv_data:
                            raise ConnectionError("Connection Failed")
                        length = length - len(recv_data)
                        data += recv_data
                    # print(f"Recv Data: {data}")
                if data:
                    response = {
                        "TimerT2ms": {"0": T2Timer_ms},
                        "TimerT2s": {"0": T2Timer_s},
                        "RackID": {"0": self.shid}, 
                        "SerialBoardID": {"0": f"{self.serialboard_id}"},
                        "Msg": {"0": f"{self.mode}"},
                        "Step": {"0": self.step},
                    }
                    # self.influxdb_obj.write_log_influxdb("INFO", f"[ToCCMS]\n {data}", self.sbid)
                    self.backup_data = data
                    data = json.loads(data.decode())
                    # self.influxdb_obj.write_json_influxdb("INFO", "[ToCCMS]\n" + self.influxdb_obj.reformat_json_horizontal(data), "request", self.sbid, "ToCCMS")
                    rsp = {
                        "DataType": {},
                        "ReturnCode": {"0": data.get("ReturnCode", {}).get("0", "")},
                        "PalletID": {},
                        "ProtectBoardID": {"0": ""},
                        "Position": {},
                        "ErrorCode": {},
                        "QRCodeID": {},
                        "Status": {"0": data.get("Status", {}).get("0", "")},
                        "RSSI": {"0": data.get("RSSI", {}).get("0", "")},
                        "WarCnt": {"0": data.get("WarCnt", {}).get("0", "")},
                    }
                    # self.logging.info(f"{json.dumps(data, indent=4)}")
                    if data.get("Msg")["0"] == "HeartbeatRequest":
                        hb_ack = {"Msg": {"0": "HeartbeatAck"}}
                        hb_ack = json.dumps(hb_ack).encode("utf-8")
                        conn_obj.settimeout(1)
                        conn_obj.sendall(struct.pack(">I", len(hb_ack)) + hb_ack)
                        # self.logging.info(f"MPD heartbeat request {self.sbid}") #{data.get("Tid")["0"]}
                        self.influxdb_obj.write_log_influxdb("DEBUG", f"MPD Heartbeat Request {self.sbid}", self.sbid)
                    elif data.get("Msg")["0"] == "HeartbeatAck":
                        # self.logging.debug(f"MPD heartbeat ack {self.sbid} {time.time() - self.last_heartbeat_sent_time:.02f}")
                        self.influxdb_obj.write_log_influxdb("DEBUG", f"CCMS Heartbeat Ack {self.sbid}", self.sbid)
                        self.influxdb_obj.write_perf_influxdb("HeartbeatRspTime", float(f"{time.time() - self.last_heartbeat_sent_time:.02f}"), self.sbid, self.shid)
                        self.last_heartbeat_timeout_time = time.time()
                    # Return measurement data
                    elif data.get("Msg")["0"] == "Data":
                        monitor_data = []
                        position_value_to_key = {v: k for k, v in data.get("Position", {}).items()}
                        sorted_position_values = sorted(position_value_to_key.keys())
                        for idx in range(1, ChInSeries + 1):
                            # Get cell QRCode
                            meas_map_res = self.meas_map_obj.query_meas_map_by_serialboard(data.get("SerialBoardID")["0"], idx)
                            # Merge measurement data
                            monitor_data.append(self.data_reorganization(meas_map_res, data, idx, position_value_to_key, sorted_position_values))

                        # curr OK status
                        # current_position = 7
                        # meas_map_res = self.meas_map_obj.query_meas_map_by_serialboard(data.get("SerialBoardID", {}).get("0"), 1)
                        # monitor_data.append(self.data_reorganization(meas_map_res, data, current_position, [], []))

                        # self.influxdb_obj.write_json_influxdb("INFO", "[MPDAck]\n" + self.influxdb_obj.reformat_json_horizontal(response), "request", self.sbid, "MPDAck")
                        self.influxdb_obj.write_json_influxdb("INFO", "[MeasData]\n" + self.influxdb_obj.format_df_mixed(pd.DataFrame(monitor_data)), "request", self.sbid, "MeasData")
                        # self.influxdb_obj.write_json_influxdb("INFO",json.dumps(response, indent=4))
                        send_data = json.dumps(response).encode("utf-8")
                        conn_obj.settimeout(1)
                        conn_obj.sendall(struct.pack(">I", len(send_data)) + send_data)
                        rsp["DataType"]["0"] = "DATA"
                        meas_map_res = self.meas_map_obj.query_meas_map_by_serialboard(data.get("SerialBoardID", {}).get("0"), 1)
                        rsp["PalletID"]["0"] = "" if not meas_map_res else meas_map_res["PalletID"]
                        rsp["ProtectBoardID"]["0"] = data.get("ProtectBoardID", {}).get("0")
                        self._raise_if_heartbeat_timeout(conn_obj)
                        return rsp, pd.DataFrame(monitor_data)
                    # Return ACK request
                    elif data.get("Msg")["0"] == "ACK":
                        rsp["DataType"]["0"] = "ACK"
                        for pos_key, pos_value in data.get("Position", {}).items():
                            meas_map_res = self.meas_map_obj.query_meas_map_by_serialboard(data.get("SerialBoardID", {}).get("0"), int(pos_value))
                            rsp["Position"][pos_key] = 0  # pos_value
                            rsp["QRCodeID"][pos_key] = ""  # None if not meas_map_res else meas_map_res['QRCodeID']
                            rsp["PalletID"]["0"] = "" if not meas_map_res else meas_map_res["PalletID"]
                        rsp["ProtectBoardID"]["0"] = data.get("ProtectBoardID", {}).get("0")
                        self.influxdb_obj.write_json_influxdb("INFO", "[MPDAck]\n" + self.influxdb_obj.reformat_json_horizontal(response), "request", self.sbid, "MPDAck")
                        self._raise_if_heartbeat_timeout(conn_obj)
                        return rsp, None
                    # Return alarm request
                    elif data.get("Msg")["0"] == "ALARM":
                        rsp["DataType"]["0"] = "ALARM"
                        monitor_data = []
                        for pos_key, pos_value in data.get("Position", {}).items():
                            meas_map_res = self.meas_map_obj.query_meas_map_by_serialboard(data.get("SerialBoardID")["0"], int(pos_value))
                            rsp["Position"][pos_key] = pos_value
                            rsp["ErrorCode"][pos_key] = data.get("ErrorCode", {}).get(pos_key, None)
                            rsp["QRCodeID"][pos_key] = None if not meas_map_res else meas_map_res["QRCodeID"]
                            rsp["PalletID"]["0"] = None if not meas_map_res else meas_map_res["PalletID"]
                        rsp["ProtectBoardID"]["0"] = data.get("ProtectBoardID", {}).get("0")
                        position_value_to_key = {v: k for k, v in data.get("Position", {}).items()}
                        sorted_position_values = sorted(position_value_to_key.keys())
                        for idx in range(1, ChInSeries + 1):
                            # Get cell QRCode
                            meas_map_res = self.meas_map_obj.query_meas_map_by_serialboard(data.get("SerialBoardID")["0"], idx)
                            # Merge measurement data
                            monitor_data.append(self.data_reorganization(meas_map_res, data, idx, position_value_to_key, sorted_position_values))

                        alarm_monitor_record = self.build_alarm_monitor_record(
                            pd.DataFrame(monitor_data)
                        )
                        if self.alarm_mssql_obj is None:
                            raise RuntimeError(
                                "BALPS_ALARM connection is not configured"
                            )
                        self.alarm_mssql_obj.upsert_alarm_monitor(
                            alarm_monitor_record,
                            alarm_uuid=self.alarm_uuid,
                        )

                        # current_position = 7
                        # if current_position in position_value_to_key:
                        #     if data.get("ErrorCode", {}).get(position_value_to_key[current_position]) in ("OC", "UC"):
                        #         meas_map_res = self.meas_map_obj.query_meas_map_by_serialboard(data.get("SerialBoardID")["0"], 1)
                        #         monitor_data.append(self.data_reorganization(meas_map_res, data, current_position, position_value_to_key, sorted_position_values))

                        # self.influxdb_obj.write_json_influxdb("INFO", "[AlarmAckESP]\n" + self.influxdb_obj.reformat_json_horizontal(response), "request", self.sbid, "AlarmAckESP")
                        self.influxdb_obj.write_json_influxdb("INFO", "[AlarmData]\n" + self.influxdb_obj.format_df_mixed(pd.DataFrame(monitor_data)), "request", self.sbid, "AlarmData")
                        # Preserve the original InfluxDB alarm records
                        # alongside the MSSQL snapshot.
                        # send_data = json.dumps(response).encode("utf-8")
                        # conn_obj.settimeout(1)
                        # conn_obj.sendall(struct.pack(">I", len(send_data)) + send_data)
                        self._raise_if_heartbeat_timeout(conn_obj)
                        return rsp, pd.DataFrame(monitor_data)
                self._raise_if_heartbeat_timeout(conn_obj)
                return None, None
            except TimeoutError:
                self._raise_if_heartbeat_timeout(conn_obj)
                return None, None
            except ConnectionResetError:
                raise
            except Exception:
                self.influxdb_obj.write_log_influxdb("ERROR", f"run_meas failed {self.sbid}\n{self.logger.get_slim_error_log()}", self.sbid)
                raise
        except (OSError, ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
            self.influxdb_obj.write_perf_influxdb("SocketDisconnect", 1.5, self.sbid, self.shid)
            self.influxdb_obj.write_log_influxdb("ERROR", f"run_meas socket failed {self.sbid}\n{self.logger.get_slim_error_log()}", self.sbid)
            conn_obj.close()
            raise
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"run_meas failed {self.sbid}\n{self.logger.get_slim_error_log()}", self.sbid)
            if hasattr(self, "backup_data"):
                self.influxdb_obj.write_log_influxdb("ERROR", f"{self.backup_data}", self.sbid)
            self.influxdb_obj.write_log_influxdb("ERROR", f"{traceback.format_exc()}")
            # self.logging.info(data)
            raise

    def data_reorganization(
        self,
        meas_map_res,
        data,
        idx,
        position_value_to_key,
        sorted_position_values
    ):
        """
        Reorganize measurement data for InfluxDB.

        Args:
            meas_map_res: Measurement mapping table result.
            data: Measurement device data.
            idx: Channel index.
            position_value_to_key: Mapping of Position value to source data key.
            sorted_position_values: Sorted list of available Position values.

        Returns:
            dict: Reorganized measurement data.
        """
        try:
            result = {}

            # Normalize channel index to integer.
            current_idx = int(idx)

            # Get error-related dictionaries once.
            error_code_data = data.get("ErrorCode", {})
            error_value_data = data.get("ErrorValue", {})

            # ---------------------------------------------------------
            # Basic information
            # ---------------------------------------------------------
            result[self.db_out[0]["field"][0]] = datetime.fromtimestamp(
                data.get("TimerT1s", {}).get("0", 0)
            )

            result[self.db_out[0]["field"][1]] = meas_map_res["StoreHouseID"]

            result[self.db_out[0]["field"][2]] = self.config_map.get(
                "PalletPosition"
            )["0"]

            result[self.db_out[0]["field"][3]] = data.get(
                "SerialBoardID", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][4]] = current_idx

            result[self.db_out[0]["field"][40]] = data.get(
                "Status", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][41]] = data.get(
                "RSSI", {}
            ).get("0", "")

            result[self.db_out[0]["field"][5]] = meas_map_res["QRCodeID"]

            result[self.db_out[0]["field"][6]] = {
                0: "OK",
                1: "NG",
                2: "Water"
            }.get(
                int(data.get("ReturnCode", {}).get("0", 0)),
                "Undefine"
            )

            # ---------------------------------------------------------
            # Cell measurement
            # Volt / Temp are still indexed by Cell 1~6 directly.
            # ---------------------------------------------------------
            result[self.db_out[0]["field"][7]] = float(
                data.get("Volt", {}).get(str(current_idx - 1), 0) / 1000
            )

            result[self.db_out[0]["field"][8]] = float(
                data.get("Temp", {}).get(str(current_idx - 1), 0) / 10
            )

            result[self.db_out[0]["field"][9]] = (
                data.get("Curr", {}).get("0", 0) / 1000
            )

            result[self.db_out[0]["field"][11]] = data.get(
                "ProtectBoardID", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][13]] = data.get(
                "FETState", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][14]] = data.get(
                "Fuse", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][15]] = data.get(
                "AFE", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][16]] = data.get(
                "WifiSTDisConn", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][17]] = data.get(
                "WifiLTDisConn", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][18]] = data.get(
                "SocketSTDisConn", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][19]] = data.get(
                "SocketLTDisConn", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][20]] = data.get(
                "HeartbeatTxCount", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][21]] = data.get(
                "HeartbeatLossCount", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][22]] = data.get(
                "HeartbeatLastRttMs", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][23]] = data.get(
                "HeartbeatRttMaxMs", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][24]] = data.get(
                "HeatbeatTimeoutFlag", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][25]] = data.get(
                "WifiReconnLastMs", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][26]] = data.get(
                "WifiReconnAvgMs", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][27]] = data.get(
                "WifiReconnTimes", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][28]] = data.get(
                "SocketReconnLastMs", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][29]] = data.get(
                "SocketReconnAvgMs", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][30]] = data.get(
                "SocketReconnMaxMs", {}
            ).get("0", 0)

            result[self.db_out[0]["field"][31]] = data.get(
                "SocketReconnTimes", {}
            ).get("0", 0)

            # ---------------------------------------------------------
            # Cell ErrorCode / ErrorValue
            #
            # IMPORTANT:
            # ErrorCode and ErrorValue must be matched through Position.
            #
            # Example:
            # Position["5"] = 7
            # ErrorValue["5"] = 2620
            #
            # This belongs to Current(Position 7), NOT Cell 6.
            # ---------------------------------------------------------
            if current_idx in sorted_position_values:
                cell_error_key = position_value_to_key.get(current_idx)
            else:
                cell_error_key = None

            if cell_error_key is not None:
                # Cell error code
                result[self.db_out[0]["field"][10]] = error_code_data.get(
                    cell_error_key,
                    "OK"
                )

                # Cell error value
                try:
                    result[self.db_out[0]["field"][38]] = float(
                        error_value_data.get(
                            cell_error_key,
                            -9999.0
                        )
                    )
                except (TypeError, ValueError):
                    result[self.db_out[0]["field"][38]] = -9999.0

            else:
                # No error information for this Cell position.
                result[self.db_out[0]["field"][10]] = "OK"
                result[self.db_out[0]["field"][38]] = -9999.0

            # ---------------------------------------------------------
            # Wire voltage
            # ---------------------------------------------------------
            wire_volt = data.get("WireVolt", {})

            result[self.db_out[0]["field"][33]] = wire_volt.get("0", 0)
            result[self.db_out[0]["field"][34]] = wire_volt.get("1", 0)
            result[self.db_out[0]["field"][35]] = wire_volt.get("2", 0)
            result[self.db_out[0]["field"][36]] = wire_volt.get("3", 0)
            result[self.db_out[0]["field"][37]] = wire_volt.get("4", 0)

            values = [
                wire_volt.get("0", 0),
                wire_volt.get("1", 0),
                wire_volt.get("2", 0),
                wire_volt.get("3", 0),
                wire_volt.get("4", 0)
            ]

            wire_voltage_threshold = self.config_map.get(
                "Cell_Delta_Wire_Voltage"
            )["0"]

            if (
                wire_voltage_threshold is None
                or str(wire_voltage_threshold).strip() == ""
            ):
                # An empty recipe protection parameter disables this alarm.
                abnormal = [False] * len(values)
            else:
                wire_voltage_threshold = int(wire_voltage_threshold)
                abnormal = [
                    value >= wire_voltage_threshold
                    for value in values
                ]

            error_pairs = []
            abnormal_start = None

            # Merge adjacent abnormal wire pairs into one channel group.
            # For example, CH1-CH2, CH2-CH3 and CH3-CH4 become
            # [CH1|CH2|CH3|CH4 NG].
            for i, is_abnormal in enumerate(abnormal + [False]):
                if is_abnormal:
                    if abnormal_start is None:
                        abnormal_start = i
                    continue

                if abnormal_start is not None:
                    channels = "|".join(
                        f"CH{channel}"
                        for channel in range(abnormal_start + 1, i + 2)
                    )
                    error_pairs.append(f"[{channels} NG]")
                    abnormal_start = None

            result[self.db_out[0]["field"][12]] = (
                " ".join(error_pairs)
                if error_pairs
                else "OK"
            )

            # ---------------------------------------------------------
            # Current ErrorCode / ErrorValue
            #
            # Position 7 is reserved for current-related errors.
            # Example:
            # Position = 7
            # ErrorCode = OC / UC
            # ErrorValue = current error value
            # ---------------------------------------------------------
            if 7 in sorted_position_values:
                current_error_key = position_value_to_key.get(7)
            else:
                current_error_key = None

            if current_error_key is not None:
                result[self.db_out[0]["field"][32]] = error_code_data.get(
                    current_error_key,
                    "OK"
                )

                try:
                    result[self.db_out[0]["field"][39]] = float(
                        error_value_data.get(
                            current_error_key,
                            -9999.0
                        )
                    )
                except (TypeError, ValueError):
                    result[self.db_out[0]["field"][39]] = -9999.0

            else:
                result[self.db_out[0]["field"][32]] = "OK"
                result[self.db_out[0]["field"][39]] = -9999.0

            return result

        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"data_reorganization failed {self.sbid}\n{self.logger.get_slim_error_log()}", self.sbid)
            raise
