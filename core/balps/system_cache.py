import json
import time
import os
import sys
from typing import TypedDict
import xml.etree.ElementTree as ET  # noqa: S405
import xml.dom.minidom as minidom  # noqa: S408
import datetime
import random
import copy

# sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from .log_mgr import logging_api


class RackFields(TypedDict, total=False):
    palletL: str | None  # JSON string
    palletR: str | None  # JSON string
    timeL: float | None  # time.time()
    timeR: float | None  # time.time()
    actual_responseL: bool
    actual_responseR: bool
    request_time: float | None  # W2002 dispatch time
    request_info: dict[str, str] | None
    response_latency_logged: set[str]


class RackInfo(TypedDict, total=False):
    palletL: str | None
    serialboardL: str | None
    protectboardL: str | None
    raw_dataL: str | None
    statusL: int | None
    stepL: int | None
    timeL: float | None
    palletR: str | None
    serialboardR: str | None
    protectboardR: str | None
    raw_dataR: str | None
    statusR: int | None
    stepR: int | None
    timeR: float | None
    stopstep: int | None


class msg_cache:
    """Maintain rack cache structure: rack_id > operation > fields"""

    W2003_RESPONSE_TIMEOUT_SECONDS = 10.0

    def __init__(self, influxdb_obj):
        try:
            # Example: cache[rack_id][operation] = pallet responses and request metadata.
            self.cache: dict[str, dict[str, RackFields]] = {}
            self.rackinfo: dict[int, RackFields] = {}
            self.logger = logging_api(filename=os.path.join("logs", f"{os.path.splitext(os.path.basename(sys.argv[0]))[0]}"), backup_count=7)
            self.logging = self.logger.get_logger()
            self.influxdb_obj = influxdb_obj
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"init failed [msg_cache]\n{self.logger.get_slim_error_log()}", "system")

    @staticmethod
    def _normalize_rack_id(rack_id):
        """Normalize display-form rack IDs such as ``R16`` to ``16``."""
        value = "" if rack_id is None else str(rack_id).strip()
        if value[:1].upper() == "R":
            value = value[1:].strip()
        return value

    def update_cache(
        self,
        rack_id: str,
        operation: str,
        pallet: str,
        data: str,
        update_time: float | None = None,
        actual_response: bool = False,
    ) -> bool:
        """
        Update cache with MPD data (JSON string from palletL or palletR).

        Args:
            rack_id: Rack ID
            operation: Operation (e.g. W1001, W2002)
            pallet: Pallet side ("L" or "R")
            data: JSON string data
            update_time: Timestamp (time.time())

        Returns:
            True when the cache entry is updated; otherwise False.
        """
        try:
            rack_id = self._normalize_rack_id(rack_id)
            if not rack_id:
                raise ValueError("Rack ID is required")
            if rack_id not in self.cache:
                self.cache[rack_id] = {}
            if operation not in self.cache[rack_id]:
                self.cache[rack_id][operation] = {"palletL": None, "palletR": None, "timeL": None, "timeR": None}

            if pallet == "L":
                self.cache[rack_id][operation]["palletL"] = data
                self.cache[rack_id][operation]["timeL"] = update_time
                self.cache[rack_id][operation]["actual_responseL"] = actual_response
            elif pallet == "R":
                self.cache[rack_id][operation]["palletR"] = data
                self.cache[rack_id][operation]["timeR"] = update_time
                self.cache[rack_id][operation]["actual_responseR"] = actual_response
            else:
                raise ValueError(f"Invalid pallet position: {pallet}")
            return True
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"update_cache failed [msg_cache]\n{self.logger.get_slim_error_log()}", "system")
            return False

    def register_request(
        self,
        rack_id: str,
        operation: str,
        request_info: dict[str, str],
        update_time: float | None = None,
    ) -> bool:
        """Register a dispatched W2002/W2003 request and its deadline."""
        try:
            rack_id = self._normalize_rack_id(rack_id)
            if not rack_id or not operation:
                raise ValueError("Rack ID and operation are required")

            timestamp = update_time if update_time is not None else time.time()
            rack_cache = self.cache.setdefault(str(rack_id), {})
            rack_cache[operation] = {
                "palletL": None,
                "palletR": None,
                "timeL": None,
                "timeR": None,
                "actual_responseL": False,
                "actual_responseR": False,
                "request_time": timestamp,
                "request_info": {
                    str(key): str(value)
                    for key, value in request_info.items()
                    if value not in (None, "")
                },
                "response_latency_logged": set(),
            }
            return True
        except Exception:
            self.influxdb_obj.write_log_influxdb(
                "ERROR",
                f"register_request failed [msg_cache]\n{self.logger.get_slim_error_log()}",
                "system",
            )
            return False

    def _build_w2002_no_response(
        self,
        rack_id: str,
        pallet: str,
        fields: RackFields,
    ) -> str:
        request_info = fields.get("request_info") or {}
        board_key = "SerialBoardID_L" if pallet == "L" else "SerialBoardID_R"
        payload = {
            "MessageName": {"0": "StoreHouseStatusRequest"},
            "TransactionID": {"0": request_info.get("TransactionID", "")},
            "TrxID": {"0": request_info.get("TrxID", "")},
            "StoreHouseID": {"0": str(rack_id)},
            "PalletPosition": {"0": pallet},
            "SerialBoardID": {"0": request_info.get(board_key, "")},
            "ReturnCode": {"0": 3},
            "ReturnMessage": {"0": "NoResponse"},
        }
        return json.dumps(payload, ensure_ascii=False)

    def _build_w2003_no_response(
        self,
        rack_id: str,
        pallet: str,
        fields: RackFields,
    ) -> str:
        request_info = fields.get("request_info") or {}
        board_key = "SerialBoardID_L" if pallet == "L" else "SerialBoardID_R"
        payload = {
            "MessageName": {"0": "StoreHouseStepCheckRequest"},
            "TransactionID": {"0": request_info.get("TransactionID", "")},
            "TrxID": {"0": request_info.get("TrxID", "")},
            "StoreHouseID": {"0": str(rack_id)},
            "PalletPosition": {"0": pallet},
            "SerialBoardID": {"0": request_info.get(board_key, "")},
            "Step": {"0": request_info.get("Step", "")},
            "ReturnCode": {"0": 3},
            "ReturnMessage": {"0": "NoResponse"},
        }
        return json.dumps(payload, ensure_ascii=False)

    def _record_task_response_latency(
        self,
        rack_id,
        operation,
        fields,
        side,
        response_wait_period,
    ):
        """Store a Task's dispatch-to-cache response time as a perf metric."""
        response_time_key = "timeL" if side == "L" else "timeR"
        pallet_key = "palletL" if side == "L" else "palletR"
        board_key = "SerialBoardID_L" if side == "L" else "SerialBoardID_R"
        response_time = fields.get(response_time_key)
        request_time = fields.get("request_time")
        response_data = fields.get(pallet_key)
        actual_response_key = (
            "actual_responseL" if side == "L" else "actual_responseR"
        )
        if (
            request_time is None
            or response_time is None
            or response_data is None
            or not fields.get(actual_response_key, False)
        ):
            return

        logged_sides = fields.setdefault("response_latency_logged", set())
        if side in logged_sides:
            return

        try:
            response_json = json.loads(response_data)
            request_info = fields.get("request_info") or {}
            task_name = str(
                request_info.get(board_key)
                or response_json.get("SerialBoardID", {}).get("0", "")
            ).strip()
            if not task_name:
                return
            elapsed = max(
                0.0,
                float(response_time) - float(request_time),
            )
            timeout_seconds = (
                response_wait_period
                if operation == "W2002"
                else self.W2003_RESPONSE_TIMEOUT_SECONDS
            )
            try:
                self.influxdb_obj.write_perf_influxdb(
                    "MPDRspLatency",
                    elapsed,
                    sbid=task_name,
                    shid=str(rack_id),
                    extra_tags={
                        "operation": operation,
                        "pallet_position": side,
                        "unit": "s",
                        "timeliness": (
                            "late" if elapsed > timeout_seconds else "within_timeout"
                        ),
                    },
                    timestamp=float(response_time),
                )
            except Exception:
                return
            logged_sides.add(side)
        except (TypeError, ValueError, json.JSONDecodeError):
            return

    @staticmethod
    def _is_w2003_transport_failure(response: str | None) -> bool:
        if not response:
            return False
        try:
            data = json.loads(response)
            return_code = int(data.get("ReturnCode", {}).get("0", 0))
            return_message = str(
                data.get("ReturnMessage", {}).get("0", "")
            )
            error_type = return_message.split(":", 1)[0].strip()
            return return_code == 1 and error_type in {
                "BrokenPipeError",
                "ConnectionAbortedError",
                "ConnectionError",
                "ConnectionResetError",
                "HeartbeatTimeoutError",
                "OSError",
                "TimeoutError",
            }
        except (TypeError, ValueError):
            return False

    def matches_active_request(
        self,
        rack_id: str,
        operation: str,
        response_data: dict,
    ) -> bool:
        """Return whether a W2002/W2003 ACK matches the pending request."""
        rack_id = self._normalize_rack_id(rack_id)
        fields = self.cache.get(rack_id, {}).get(operation)
        if not fields:
            return False

        request_info = fields.get("request_info") or {}
        matched_identifier = False
        for key in ("TransactionID", "TrxID"):
            expected = request_info.get(key)
            actual = response_data.get(key)
            if isinstance(actual, dict):
                actual = actual.get("0")
            if expected and actual:
                if str(expected) != str(actual):
                    return False
                matched_identifier = True
        return matched_identifier

    def build_pallet_json(self, return_code: int) -> str:
        """
        Create No Response Json for missing pallet data.

        Args:
            return_code: return code number

        Returns:
            None
        """
        return json.dumps({"MessageName": {"0": "NoResponse"}, "ReturnCode": {"0": return_code}})

    def get_ready_operations_cache(self, response_wait_period: float = 15.0, response_alarm_wait_period: float = 2, validity_period: float = 10.0) -> list[tuple[str, str, RackFields]] | list:
        """
        Return one ready rack operation at a time in FIFO order.
        Rules:
        1. Return immediately when both pallet responses are available and valid.
        2. When only one pallet responds, wait for a short synchronization period.
        3. After the synchronization period, mark the missing pallet as NoResponse.
        4. Registered W2002 requests use response_wait_period as their deadline.
        5. Registered W2003 requests time out from dispatch.
        6. Replace stale pallet data with NoResponse.

        Args:
            response_wait_period: Maximum time from W2002 request registration
                to receive matching Task responses. If both Rack Tasks respond
                before the deadline, return them immediately. At the deadline,
                mark missing or late Task responses as NoResponse.
            response_alarm_wait_period: Time to wait before triggering an alarm for a missing pallet.
            validity_period: Maximum valid age of pallet data.

        Returns:
            A list containing one ready rack operation, or an empty list.
        """
        try:
            now = time.time()
            for rack_id, operations in self.cache.items():
                for operation, fields in operations.items():
                    # W3001 only stores the latest pallet status.
                    # It must not be sent directly to the upper layer.
                    if operation == "W3001":
                        continue

                    pallet_left = fields.get("palletL")
                    pallet_right = fields.get("palletR")
                    time_left = fields.get("timeL")
                    time_right = fields.get("timeR")
                    if operation in ("W2002", "W2003"):
                        self._record_task_response_latency(
                            rack_id,
                            operation,
                            fields,
                            "L",
                            response_wait_period,
                        )
                        self._record_task_response_latency(
                            rack_id,
                            operation,
                            fields,
                            "R",
                            response_wait_period,
                        )
                    message_name_l = json.loads(fields.get("palletL") or "{}").get("MessageName", {}).get("0", None)
                    message_name_r = json.loads(fields.get("palletR") or "{}").get("MessageName", {}).get("0", None)
                    left_ready = pallet_left is not None
                    right_ready = pallet_right is not None

                    left_stale = (
                        time_left is not None
                        and now - time_left >= validity_period
                    )

                    right_stale = (
                        time_right is not None
                        and now - time_right >= validity_period
                    )

                    if left_ready and left_stale:
                        fields["palletL"] = self.build_pallet_json(3)

                    if right_ready and right_stale:
                        fields["palletR"] = self.build_pallet_json(3)

                    if operation == "W2003":
                        request_time = fields.get("request_time")
                        if request_time is not None:
                            has_transport_failure = any(
                                self._is_w2003_transport_failure(
                                    fields.get(pallet_key)
                                )
                                for pallet_key in ("palletL", "palletR")
                            )
                            if (
                                left_ready
                                and right_ready
                                and not has_transport_failure
                            ):
                                return [(rack_id, operation, fields)]

                            if (
                                now - float(request_time)
                                >= self.W2003_RESPONSE_TIMEOUT_SECONDS
                            ):
                                if not left_ready:
                                    fields["palletL"] = self._build_w2003_no_response(
                                        str(rack_id), "L", fields
                                    )
                                if not right_ready:
                                    fields["palletR"] = self._build_w2003_no_response(
                                        str(rack_id), "R", fields
                                    )
                                return [(rack_id, operation, fields)]
                            continue

                    if operation == "W2002":
                        request_time = fields.get("request_time")
                        if request_time is not None:
                            response_deadline = (
                                float(request_time) + response_wait_period
                            )
                            if now >= response_deadline:
                                # A response received after the request deadline
                                # is too late to satisfy this operation. Checking
                                # timestamps also prevents late responses from
                                # bypassing the timeout when both arrive between
                                # aggregator polls.
                                if (
                                    not left_ready
                                    or (
                                        time_left is not None
                                        and time_left > response_deadline
                                    )
                                ):
                                    fields["palletL"] = self._build_w2002_no_response(
                                        str(rack_id), "L", fields
                                    )
                                if (
                                    not right_ready
                                    or (
                                        time_right is not None
                                        and time_right > response_deadline
                                    )
                                ):
                                    fields["palletR"] = self._build_w2002_no_response(
                                        str(rack_id), "R", fields
                                    )
                                return [(rack_id, operation, fields)]

                            if left_ready and right_ready:
                                return [(rack_id, operation, fields)]
                            continue

                    if left_ready and right_ready:
                        return [(rack_id, operation, fields)]
                    
                    if left_ready and not right_ready:
                        if (
                            time_left is not None
                            and now - time_left >= response_wait_period
                            or operation == 'W2004'
                            or (operation == 'W1001' and now - time_left >= response_alarm_wait_period)
                        ):
                            self.influxdb_obj.write_log_influxdb("WARM", f"Left Ready [{message_name_l}] | Right Miss [{message_name_r}] | R{rack_id}", "system")
                            fields["palletR"] = self.build_pallet_json(3)
                            return [(rack_id, operation, fields)]

                        continue

                    if right_ready and not left_ready:
                        if (
                            time_right is not None
                            and now - time_right >= response_wait_period
                            or operation == 'W2004'
                            or (operation == 'W1001' and now - time_right >= response_alarm_wait_period)
                        ):
                            self.influxdb_obj.write_log_influxdb("WARM", f"Right Ready [{message_name_r}] | Left Miss [{message_name_l}] | R{rack_id}", "system")
                            print(f"""Right Ready {now - time_right}""")
                            fields["palletL"] = self.build_pallet_json(3)

                            return [(rack_id, operation, fields)]

                        continue

                    reference_times = [
                        timestamp
                        for timestamp in (time_left, time_right)
                        if timestamp is not None
                    ]

                    if (
                        reference_times
                        and now - min(reference_times) >= response_wait_period
                    ):
                        fields["palletL"] = self.build_pallet_json(3)
                        fields["palletR"] = self.build_pallet_json(3)
                        return [(rack_id, operation, fields)]

        except Exception:
            # Log any unexpected error to InfluxDB with slimmed error trace
            self.influxdb_obj.write_log_influxdb("ERROR", f"get_ready_operations_cache failed [msg_cache]\n{self.logger.get_slim_error_log()}", "system")
        return []

    def clear_operation_cache(self, rack_id: str, operation: str):
        """
        Consume operation cache after preparing its upstream response.

        Args:
            rack_id: Rack ID
            operation: Operation (e.g. W1001, W2002)

        Returns:
            None
        """
        try:
            rack_id = self._normalize_rack_id(rack_id)
            if rack_id in self.cache and operation in self.cache[rack_id]:
                # self.cache[rack_id][operation] = {"palletL": None, "palletR": None, "timeL": None, "timeR": None}
                del self.cache[rack_id][operation]
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"clear_operation_cache failed [msg_cache]\n{self.logger.get_slim_error_log()}", "system")

    def clear_rack_state(self, rack_id: str):
        """Remove all in-memory operation and status data for one Rack.

        A W2002 request replaces the board pair assigned to a Rack. If that
        request fails before the new mapping is committed, retaining the old
        cache lets a following W2003 target the previous cycle's
        SerialBoardIDs. Clearing the complete Rack snapshot makes the failed
        cycle fail closed instead.
        """
        try:
            normalized_rack_id = self._normalize_rack_id(rack_id)
            self.cache.pop(normalized_rack_id, None)
            try:
                self.rackinfo.pop(int(normalized_rack_id), None)
            except (TypeError, ValueError):
                self.rackinfo.pop(normalized_rack_id, None)
            return True
        except Exception:
            self.influxdb_obj.write_log_influxdb(
                "ERROR",
                f"clear_rack_state failed [msg_cache]\n{self.logger.get_slim_error_log()}",
                "system",
            )
            return False

    def update_rack_info(self, rack_id: int, **kwargs) -> None:
        """
        Update fields of a specific rack.
        Only updates keys defined in RackInfo.

        Args:
            rack_id: Rack ID
            kwargs: Key-value pairs to update in RackInfo

        Returns:
            None
        """
        try:
            if rack_id not in self.rackinfo:
                self.rackinfo[rack_id] = {}

            for key, value in kwargs.items():
                if key in RackInfo.__annotations__:
                    self.rackinfo[rack_id][key] = value
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"update_rack_info failed [msg_cache]\n{self.logger.get_slim_error_log()}", "system")

    def get_rack_info(self, rack_id: int) -> RackInfo | None:
        """
        Get a deep copy of rack info by rack_id.
        Returns None if rack_id does not exist.

        Args:
            rack_id: Rack ID

        Returns:
            Rack info list
        """
        try:
            if rack_id not in self.rackinfo:
                return None
            return copy.deepcopy(self.rackinfo[rack_id])
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"get_rack_info failed [msg_cache]\n{self.logger.get_slim_error_log()}", "system")


class msg_aggeregation:
    """Aggregator that polls cache and decides when to send data back to central system."""

    def __init__(self, cache: msg_cache, influxdb_obj, mssql_obj=None):
        try:
            self.cache = cache
            self.logger = cache.logger
            self.logging = cache.logging
            self.influxdb_obj = influxdb_obj
            self.mssql_obj = mssql_obj
            self.meas_map_obj = None
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"init failed [msg_aggeregation]\n{self.logger.get_slim_error_log()}", "system")

    @staticmethod
    def _operation_failed(fields: RackFields) -> bool:
        """Return True when either pallet reports a non-zero result."""
        for pallet_key in ("palletL", "palletR"):
            raw_pallet = fields.get(pallet_key)
            if not raw_pallet:
                return True
            try:
                pallet = json.loads(raw_pallet)
                return_code = int(
                    pallet.get("ReturnCode", {}).get("0", 0)
                )
            except (TypeError, ValueError, json.JSONDecodeError):
                return True
            if return_code != 0:
                return True
        return False

    def _clear_failed_rack_state(self, rack_id, meas_map_obj):
        """Invalidate every state source after a failed Task operation."""
        self.cache.clear_rack_state(rack_id)
        mapping_obj = meas_map_obj
        if not callable(
            getattr(mapping_obj, "delete_serial_board_id_entry", None)
        ):
            mapping_obj = getattr(self, "meas_map_obj", None)
        if mapping_obj is not None:
            try:
                mapping_obj.delete_serial_board_id_entry(rack_id)
            except Exception:
                pass

        if self.mssql_obj is None:
            return

        clear_task_table = getattr(self.mssql_obj, "clear_task_table", None)
        if callable(clear_task_table):
            try:
                clear_task_table(rack_id=rack_id)
            except Exception:
                pass

        delete_rack_status = getattr(
            self.mssql_obj,
            "delete_rack_status",
            None,
        )
        if callable(delete_rack_status):
            try:
                delete_rack_status(self.mssql_obj, rack_id)
            except Exception:
                pass

    def process_ready(self, meas_map_obj):
        """Check ready operations and prepare reply messages.

        Args:
            None

        Returns:
            Transaction id
        """
        try:
            request_xml = ""
            msg_name = ""
            rack_id = "0"
            ready_ops = self.cache.get_ready_operations_cache()

            for rack_id, operation, fields in ready_ops:
                if operation == "W1001":
                    msg_name, request_xml = self.create_request_w1001_xml(rack_id, fields)
                elif operation == "W2002":
                    msg_name, request_xml = self.create_reply_w2002_xml(rack_id, fields, meas_map_obj)
                elif operation == "W2003":
                    msg_name, request_xml = self.create_reply_w2003_xml(rack_id, fields, meas_map_obj)
                elif operation == "W2004":
                    msg_name, request_xml = self.create_reply_w2004_xml(rack_id, fields, meas_map_obj)
                elif operation == "W2005":
                    msg_name, request_xml = self.create_reply_w2005_xml(
                        rack_id,
                        fields,
                        meas_map_obj,
                    )

                # W2002/W2003 outer replies are intentionally normalized to
                # ReturnCode=0 for CCS compatibility. Use the pallet result
                # before consuming the cache so a failed operation still
                # invalidates the Rack and cannot be followed by a W2003 that
                # reuses a previous cycle's SerialBoardIDs.
                if (
                    operation in ("W2002", "W2003")
                    and self._operation_failed(fields)
                ):
                    self._clear_failed_rack_state(
                        rack_id,
                        meas_map_obj,
                    )
                if operation != "W3001":
                    # Consume the rack operation before returning its single
                    # combined CCS reply. Late Task ACKs cannot emit another one.
                    self.cache.clear_operation_cache(rack_id, operation)
                else:
                    continue
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"process_ready failed [msg_aggeregation]\n{self.logger.get_slim_error_log()}", "system")
        return str(rack_id), msg_name, request_xml

    def generate_transaction_id(self):
        """
        Transaction id generation failed

        Args:
            None

        Returns:
            Transaction id
        """
        try:
            current_time = datetime.datetime.now().strftime("%Y%m%d%H%M%S%f")[:17]
            random_number = f"{random.randint(0, 999):03d}"  # noqa: S311
            transaction_id = current_time + random_number
            return transaction_id
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"generate_transaction_id failed [msg_aggeregation]\n{self.logger.get_slim_error_log()}", "system")

    def _resolve_no_response_serialboard_ids(
        self,
        rack_id,
        retcodeL,
        retcodeR,
        palletL,
        palletR,
    ):
        """Resolve missing no-response IDs from the rack's active Tasks."""
        serialboardidL = str(
            palletL.get("SerialBoardID", {}).get("0", "") or ""
        ).strip()
        serialboardidR = str(
            palletR.get("SerialBoardID", {}).get("0", "") or ""
        ).strip()

        missing_left = retcodeL == 3 and not serialboardidL
        missing_right = retcodeR == 3 and not serialboardidR
        if not (missing_left or missing_right) or self.mssql_obj is None:
            return serialboardidL, serialboardidR

        try:
            numeric_rack_id = int(rack_id)
            query = f"""
                SELECT [task_name], [pallet_info]
                FROM [BALPS].[dbo].[Task]
                WHERE [sh_id] = {numeric_rack_id}
                  AND [active] = 1
                  AND [is_delete] = 0
            """
            task_rows = self.mssql_obj.query_db_pd(query)
            if task_rows is None or task_rows.empty:
                return serialboardidL, serialboardidR

            task_ids_by_side = {"L": set(), "R": set()}
            for task in task_rows.itertuples(index=False):
                task_name = str(getattr(task, "task_name", "") or "").strip()
                pallet_info = getattr(task, "pallet_info", "")
                if not task_name or not pallet_info:
                    continue

                try:
                    task_pallet = ET.fromstring(str(pallet_info))
                except ET.ParseError:
                    continue

                pallet_position = (
                    task_pallet.findtext(".//PalletPosition") or ""
                ).strip().upper()
                if pallet_position in task_ids_by_side:
                    task_ids_by_side[pallet_position].add(task_name)

            # Use a DB fallback only when the active Task uniquely identifies
            # the SerialBoardID for that pallet side.
            if missing_left and len(task_ids_by_side["L"]) == 1:
                serialboardidL = next(iter(task_ids_by_side["L"]))
            if missing_right and len(task_ids_by_side["R"]) == 1:
                serialboardidR = next(iter(task_ids_by_side["R"]))
        except Exception:
            self.influxdb_obj.write_log_influxdb(
                "WARNING",
                (
                    "Failed to resolve active Task SerialBoardID "
                    f"for Rack [{rack_id}]\n"
                    f"{self.logger.get_slim_error_log()}"
                ),
                "system",
            )

        return serialboardidL, serialboardidR

    def get_ng_status(
        self,
        retcodeL: int,
        retcodeR: int,
        retmsgL=None,
        retmsgR=None,
        serialboardidL=None,
        serialboardidR=None,
    ) -> tuple[int, str, str]:
        """Return NG status code, status text, and return message.
        Priority order: Water > NG > NoResponse > Other > OK

        Args:
            retcodeL: Return code for left pallet
            retcodeR: Return code for right pallet
            retmsgL: Return message for the left pallet
            retmsgR: Return message for the right pallet
            serialboardidL: SerialBoardID for the left pallet
            serialboardidR: SerialBoardID for the right pallet

        Returns:
            Code number, status text, and return message
        """
        code_map = {
            0: "OK",
            1: "NG",
            2: "Water",
            3: "NoResponse",
        }

        # Define severity order (lower value = higher priority)
        severity = {
            2: 1,  # Water
            1: 2,  # NG
            3: 3,  # NoResponse
            -1: 4,  # Other (catch-all)
            0: 5,  # OK (lowest priority)
        }

        # Normalize both codes
        codes = []
        for c in (retcodeL, retcodeR):
            if c in code_map:
                codes.append(c)
            else:
                codes.append(-1)  # treat unknown as Other

        # Pick the one with highest severity (smallest severity value)
        best_code = min(codes, key=lambda c: severity[c])
        status = code_map.get(best_code, "Other")

        left_no_response = retcodeL == 3
        right_no_response = retcodeR == 3

        if left_no_response and right_no_response:
            msg = "Left and Right Pallet No Response"
            no_response_ids = []
            if serialboardidL:
                no_response_ids.append(f"lsbid: {serialboardidL}")
            if serialboardidR:
                no_response_ids.append(f"rsbid: {serialboardidR}")
            if no_response_ids:
                msg += f" ({'; '.join(no_response_ids)})"
        elif left_no_response:
            msg = "Left Pallet No Response"
            if serialboardidL:
                msg += f" (SerialBoardID: {serialboardidL})"
        elif right_no_response:
            msg = "Right Pallet No Response"
            if serialboardidR:
                msg += f" (SerialBoardID: {serialboardidR})"
        elif retmsgL or retmsgR:
            msg = retmsgL if retmsgL == retmsgR else " or ".join(
                msg for msg in [retmsgL, retmsgR] if msg
            )
        else:
            msg = ""

        return best_code, status, msg

    @staticmethod
    def get_request_value(
        pallet_l,
        pallet_r,
        fallback_task_info,
        key,
        default="",
        expected_message_name=None,
    ):
        """Get request metadata from the matching cached ACK or TaskInfo."""
        for pallet in (pallet_l, pallet_r):
            if not isinstance(pallet, dict):
                continue

            if expected_message_name:
                message_name = pallet.get("MessageName", {})
                if isinstance(message_name, dict):
                    message_name = message_name.get("0")
                expected_message_names = {expected_message_name}
                if expected_message_name.endswith("Request"):
                    expected_message_names.add(
                        f"{expected_message_name[:-len('Request')]}Reply"
                    )
                if message_name not in expected_message_names:
                    continue

            value = pallet.get(key, {})
            if isinstance(value, dict):
                value = value.get("0")
            if value not in (None, ""):
                return str(value)

        if fallback_task_info is not None:
            try:
                value = fallback_task_info.get(key)
                if isinstance(value, dict):
                    value = value.get("0")
                if value not in (None, ""):
                    return str(value)
            except Exception:
                pass

        return default

    def create_request_w1001_xml(self, rack_id, rsp: dict):
        """
        W1001 request handler - alarm report (Rack Level, merged L+R)

        Args:
            rack_id: Rack ID
            rsp: merged AlarmStopReport dict

        Returns:
            XML string
        """
        try:
            palletL = json.loads(rsp["palletL"])
            palletR = json.loads(rsp["palletR"])
            if palletL.get("MessageName", {}).get("0") == "ESPRequest" and palletR.get("MessageName", {}).get("0") == "ESPRequest":
                return "", ""

            root = ET.Element("MESSAGE")

            trid = self.generate_transaction_id()
            header = ET.SubElement(root, "HEADER")
            ET.SubElement(header, "MESSAGENAME").text = "AlarmStopReport"
            ET.SubElement(header, "TRANSACTIONID").text = trid
            ET.SubElement(header, "REPLYSUBJECTNAME").text = ""
            ET.SubElement(header, "INBOXNAME").text = ""
            ET.SubElement(header, "LISTENER").text = ""

            body = ET.SubElement(root, "BODY")
            ET.SubElement(body, "TRX_ID").text = trid

            retcodeL = int(palletL.get("ReturnCode", {}).get("0", 0))
            retcodeR = int(palletR.get("ReturnCode", {}).get("0", 0))
            retmsgL = palletL.get("ReturnMessage", {}).get("0", "")
            retmsgR = palletR.get("ReturnMessage", {}).get("0", "")
            serialboardidL, serialboardidR = self._resolve_no_response_serialboard_ids(
                rack_id,
                retcodeL,
                retcodeR,
                palletL,
                palletR,
            )
            code, status, msg = self.get_ng_status(
                retcodeL,
                retcodeR,
                retmsgL,
                retmsgR,
                serialboardidL=serialboardidL,
                serialboardidR=serialboardidR,
            )

            ET.SubElement(body, "NGStatus").text = status
            ET.SubElement(body, "StoreHouseID").text = str(rack_id)

            err_info_list = ET.SubElement(body, "ErrorInfoList")
            if palletL.get("MessageName", {}).get("0") == "AlarmStopReport":
                pallet = ET.SubElement(err_info_list, "Pallet")
                ET.SubElement(pallet, "PalletID").text = palletL.get("PalletID", {}).get("0", "")
                ET.SubElement(pallet, "SerialBoardID").text = palletL.get("SerialBoardID", {}).get("0", "")
                ET.SubElement(pallet, "DRCID").text = palletL.get("ProtectBoardID", {}).get("0", "")

                qr_list = ET.SubElement(pallet, "QRCodeList")
                positions = palletL.get("Position", {})
                qrcodes = palletL.get("QRCodeID", {})

                for key, pos in positions.items():
                    qrcode = ET.SubElement(qr_list, "QRCode")
                    ET.SubElement(qrcode, "Position").text = str(pos)
                    ET.SubElement(qrcode, "QRCODEID").text = qrcodes.get(str(key), "")

            if palletR.get("MessageName", {}).get("0") == "AlarmStopReport":
                pallet = ET.SubElement(err_info_list, "Pallet")
                ET.SubElement(pallet, "PalletID").text = palletR.get("PalletID", {}).get("0", "")
                ET.SubElement(pallet, "SerialBoardID").text = palletR.get("SerialBoardID", {}).get("0", "")
                ET.SubElement(pallet, "DRCID").text = palletR.get("ProtectBoardID", {}).get("0", "")

                qr_list = ET.SubElement(pallet, "QRCodeList")
                positions = palletR.get("Position", {})
                qrcodes = palletR.get("QRCodeID", {})

                for key, pos in positions.items():
                    qrcode = ET.SubElement(qr_list, "QRCode")
                    ET.SubElement(qrcode, "Position").text = str(pos)
                    ET.SubElement(qrcode, "QRCODEID").text = qrcodes.get(str(key), "")

            # RETURN
            ret = ET.SubElement(root, "RETURN")
            ET.SubElement(ret, "RETURNCODE").text = str(code)
            ET.SubElement(ret, "RETURNMESSAGE").text = msg

            return "AlarmStopReport", ET.tostring(root, encoding="utf-8", short_empty_elements=False)

        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"create_request_w1001_xml failed [msg_aggeregation]\n{self.logger.get_slim_error_log()}", "system")

    def create_reply_w2002_xml(self, rack_id, rsp: dict, meas_map_obj):
        """
        W2002 reply handler - Config storehouse

        Args:
            rack_id: Rack ID
            rsp: merged StoreHouseStatusReply dict

        Returns:
            XML string
        """
        try:
            palletL = json.loads(rsp["palletL"])
            palletR = json.loads(rsp["palletR"])

            root = ET.Element("MESSAGE")

            transactionid = self.get_request_value(
                palletL,
                palletR,
                meas_map_obj,
                "TransactionID",
                expected_message_name="StoreHouseStatusRequest",
            )
            trxid = self.get_request_value(
                palletL,
                palletR,
                meas_map_obj,
                "TrxID",
                expected_message_name="StoreHouseStatusRequest",
            )
            header = ET.SubElement(root, "HEADER")
            ET.SubElement(header, "MESSAGENAME").text = "StoreHouseStatusReply"
            ET.SubElement(header, "TRANSACTIONID").text = transactionid
            ET.SubElement(header, "REPLYSUBJECTNAME").text = ""
            ET.SubElement(header, "INBOXNAME").text = ""
            ET.SubElement(header, "LISTENER").text = ""

            body = ET.SubElement(root, "BODY")
            ET.SubElement(body, "TRX_ID").text = trxid
            ET.SubElement(body, "StoreHouseID").text = str(rack_id)

            retcodeL = int(palletL.get("ReturnCode", {}).get("0", 0))
            retcodeR = int(palletR.get("ReturnCode", {}).get("0", 0))
            retmsgL = palletL.get("ReturnMessage", {}).get("0", "")
            retmsgR = palletR.get("ReturnMessage", {}).get("0", "")
            serialboardidL, serialboardidR = self._resolve_no_response_serialboard_ids(
                rack_id,
                retcodeL,
                retcodeR,
                palletL,
                palletR,
            )
            code, status, msg = self.get_ng_status(
                retcodeL,
                retcodeR,
                retmsgL,
                retmsgR,
                serialboardidL=serialboardidL,
                serialboardidR=serialboardidR,
            )

            ret = ET.SubElement(root, "RETURN")
            ET.SubElement(ret, "RETURNCODE").text = "0" #str(code)
            ET.SubElement(ret, "RETURNMESSAGE").text = msg

            return "StoreHouseStatusReply", ET.tostring(root, encoding="utf-8", short_empty_elements=False)
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"create_reply_w2002_xml failed [msg_aggeregation]\n{self.logger.get_slim_error_log()}", "system")
            raise

    def create_reply_w2003_xml(self, rack_id, rsp: dict, meas_map_obj):
        """
        W2003 reply handler - Switch storehouse step

        Args:
            rack_id: Rack ID
            rsp: merged StoreHouseStepCheckReply dict

        Returns:
            XML string
        """
        try:
            palletL = json.loads(rsp["palletL"])
            palletR = json.loads(rsp["palletR"])

            root = ET.Element("MESSAGE")

            transactionid = self.get_request_value(
                palletL,
                palletR,
                meas_map_obj,
                "TransactionID",
                expected_message_name="StoreHouseStepCheckRequest",
            )
            trxid = self.get_request_value(
                palletL,
                palletR,
                meas_map_obj,
                "TrxID",
                expected_message_name="StoreHouseStepCheckRequest",
            )
            header = ET.SubElement(root, "HEADER")
            ET.SubElement(header, "MESSAGENAME").text = "StoreHouseStepCheckReply"
            ET.SubElement(header, "TRANSACTIONID").text = transactionid
            ET.SubElement(header, "REPLYSUBJECTNAME").text = ""
            ET.SubElement(header, "INBOXNAME").text = ""
            ET.SubElement(header, "LISTENER").text = ""

            body = ET.SubElement(root, "BODY")
            ET.SubElement(body, "TRX_ID").text = trxid

            retcodeL = int(palletL.get("ReturnCode", {}).get("0", 0))
            retcodeR = int(palletR.get("ReturnCode", {}).get("0", 0))
            retmsgL = palletL.get("ReturnMessage", {}).get("0", "")
            retmsgR = palletR.get("ReturnMessage", {}).get("0", "")
            serialboardidL, serialboardidR = self._resolve_no_response_serialboard_ids(
                rack_id,
                retcodeL,
                retcodeR,
                palletL,
                palletR,
            )
            code, status, msg = self.get_ng_status(
                retcodeL,
                retcodeR,
                retmsgL,
                retmsgR,
                serialboardidL=serialboardidL,
                serialboardidR=serialboardidR,
            )

            ET.SubElement(body, "NGStatus").text = "OK" #status
            ET.SubElement(body, "StoreHouseID").text = str(rack_id)

            error_info_list = ET.SubElement(body, "ErrorInfoList")
            if retcodeL in (1, 2):
                pallet = ET.SubElement(error_info_list, "Pallet")
                ET.SubElement(pallet, "PalletID").text = palletL.get("PalletID", {}).get("0", "")
                ET.SubElement(pallet, "SerialBoardID").text = palletL.get("SerialBoardID", {}).get("0", "")
                ET.SubElement(pallet, "DRCID").text = palletL.get("SerialBoardID", {}).get("0", "")

                qr_list = ET.SubElement(pallet, "QRCodeList")
                positions = palletL.get("Position", {})
                qrcodes = palletL.get("QRCodeID", {})
                for key, pos in positions.items():
                    qrcode = ET.SubElement(qr_list, "QRCode")
                    ET.SubElement(qrcode, "Position").text = str(pos)
                    ET.SubElement(qrcode, "QRCODEID").text = qrcodes.get(str(key), "")

            if retcodeR in (1, 2):
                pallet = ET.SubElement(error_info_list, "Pallet")
                ET.SubElement(pallet, "PalletID").text = palletR.get("PalletID", {}).get("0", "")
                ET.SubElement(pallet, "SerialBoardID").text = palletR.get("SerialBoardID", {}).get("0", "")
                ET.SubElement(pallet, "DRCID").text = palletR.get("SerialBoardID", {}).get("0", "")

                qr_list = ET.SubElement(pallet, "QRCodeList")
                positions = palletR.get("Position", {})
                qrcodes = palletR.get("QRCodeID", {})
                for key, pos in positions.items():
                    qrcode = ET.SubElement(qr_list, "QRCode")
                    ET.SubElement(qrcode, "Position").text = str(pos)
                    ET.SubElement(qrcode, "QRCODEID").text = qrcodes.get(str(key), "")

            ret = ET.SubElement(root, "RETURN")
            ET.SubElement(ret, "RETURNCODE").text = "0" #str(code)
            ET.SubElement(ret, "RETURNMESSAGE").text = msg

            return "StoreHouseStepCheckReply", ET.tostring(root, encoding="utf-8", short_empty_elements=False)
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"create_reply_w2003_xml failed [msg_aggeregation]\n{self.logger.get_slim_error_log()}", "system")
            raise

    def create_reply_w2004_xml(self, rack_id, rsp: dict, meas_map_obj):
        """
        W2004 reply handler - Get storehouse status

        Args:
            rack_id: Rack ID
            rsp: merged StoreHouseNGCheckReply dict

        Returns:
            XML string
        """
        try:
            palletL = json.loads(rsp["palletL"])
            palletR = json.loads(rsp["palletR"])

            root = ET.Element("MESSAGE")

            transactionid = self.get_request_value(
                palletL,
                palletR,
                meas_map_obj,
                "TransactionID",
                expected_message_name="StoreHouseNGCheckRequest",
            )
            trxid = self.get_request_value(
                palletL,
                palletR,
                meas_map_obj,
                "TrxID",
                expected_message_name="StoreHouseNGCheckRequest",
            )
            header = ET.SubElement(root, "HEADER")
            ET.SubElement(header, "MESSAGENAME").text = "StoreHouseNGCheckReply"
            ET.SubElement(header, "TRANSACTIONID").text = transactionid
            ET.SubElement(header, "REPLYSUBJECTNAME").text = ""
            ET.SubElement(header, "INBOXNAME").text = ""
            ET.SubElement(header, "LISTENER").text = ""

            body = ET.SubElement(root, "BODY")
            ET.SubElement(body, "TRX_ID").text = trxid

            retcodeL = int(palletL.get("ReturnCode", {}).get("0", 0))
            retcodeR = int(palletR.get("ReturnCode", {}).get("0", 0))
            retmsgL = palletL.get("ReturnMessage", {}).get("0", "")
            retmsgR = palletR.get("ReturnMessage", {}).get("0", "")
            serialboardidL, serialboardidR = self._resolve_no_response_serialboard_ids(
                rack_id,
                retcodeL,
                retcodeR,
                palletL,
                palletR,
            )
            code, status, msg = self.get_ng_status(
                retcodeL,
                retcodeR,
                retmsgL,
                retmsgR,
                serialboardidL=serialboardidL,
                serialboardidR=serialboardidR,
            )

            ET.SubElement(body, "NGStatus").text = "OK" #status
            ET.SubElement(body, "StoreHouseID").text = str(rack_id)

            error_info_list = ET.SubElement(body, "ErrorInfoList")
            if retcodeL == 1 or retcodeL == 2:
                pallet = ET.SubElement(error_info_list, "Pallet")
                ET.SubElement(pallet, "PalletID").text = palletL.get("PalletID", {}).get("0", "")
                ET.SubElement(pallet, "SerialBoardID").text = palletL.get("SerialBoardID", {}).get("0", "")
                ET.SubElement(pallet, "DRCID").text = palletL.get("SerialBoardID", {}).get("0", "")

                qr_list = ET.SubElement(pallet, "QRCodeList")
                positions = palletL.get("Position", {})
                qrcodes = palletL.get("QRCodeID", {})
                for key, pos in positions.items():
                    qrcode = ET.SubElement(qr_list, "QRCode")
                    ET.SubElement(qrcode, "Position").text = str(pos)
                    ET.SubElement(qrcode, "QRCODEID").text = qrcodes.get(str(key), "")

            if retcodeR == 1 or retcodeR == 2:
                pallet = ET.SubElement(error_info_list, "Pallet")
                ET.SubElement(pallet, "PalletID").text = palletR.get("PalletID", {}).get("0", "")
                ET.SubElement(pallet, "SerialBoardID").text = palletR.get("SerialBoardID", {}).get("0", "")
                ET.SubElement(pallet, "DRCID").text = palletR.get("SerialBoardID", {}).get("0", "")

                qr_list = ET.SubElement(pallet, "QRCodeList")
                positions = palletR.get("Position", {})
                qrcodes = palletR.get("QRCodeID", {})
                for key, pos in positions.items():
                    qrcode = ET.SubElement(qr_list, "QRCode")
                    ET.SubElement(qrcode, "Position").text = str(pos)
                    ET.SubElement(qrcode, "QRCODEID").text = qrcodes.get(str(key), "")

            ret = ET.SubElement(root, "RETURN")
            ET.SubElement(ret, "RETURNCODE").text = "0" #str(code)
            ET.SubElement(ret, "RETURNMESSAGE").text = msg

            return "StoreHouseNGCheckReply", ET.tostring(root, encoding="utf-8", short_empty_elements=False)
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"create_reply_w2004_xml failed [msg_aggeregation]\n{self.logger.get_slim_error_log()}", "system")
            raise

    def create_reply_w2005_xml(self, rack_id, rsp: dict, meas_map_obj):
        """
        W2005 reply handler - Stop storehouse

        Args:
            rack_id: Rack ID
            rsp: merged JudgmentCompletionNotificationReply dict
            meas_map_obj: fallback TaskInfo for a normal completion reply

        Returns:
            XML string
        """
        try:
            palletL = json.loads(rsp["palletL"])
            palletR = json.loads(rsp["palletR"])

            root = ET.Element("MESSAGE")

            transactionid = self.get_request_value(
                palletL,
                palletR,
                meas_map_obj,
                "TransactionID",
                expected_message_name="JudgmentCompletionNotificationRequest",
            )
            trxid = self.get_request_value(
                palletL,
                palletR,
                meas_map_obj,
                "TrxID",
                expected_message_name="JudgmentCompletionNotificationRequest",
            )
            header = ET.SubElement(root, "HEADER")
            ET.SubElement(header, "MESSAGENAME").text = "JudgmentCompletionNotificationReply"
            ET.SubElement(header, "TRANSACTIONID").text = transactionid
            ET.SubElement(header, "REPLYSUBJECTNAME").text = ""
            ET.SubElement(header, "INBOXNAME").text = ""
            ET.SubElement(header, "LISTENER").text = ""

            body = ET.SubElement(root, "BODY")
            ET.SubElement(body, "TRX_ID").text = trxid
            ET.SubElement(body, "StoreHouseID").text = str(rack_id)

            request_name = "JudgmentCompletionNotificationRequest"
            cached_exception_acks = [
                pallet
                for pallet in (palletL, palletR)
                if pallet.get("MessageName", {}).get("0", "") == request_name
                and int(pallet.get("ReturnCode", {}).get("0", 0)) == 1
            ]

            if cached_exception_acks:
                code = 1
                messages = [
                    pallet.get("ReturnMessage", {}).get("0", "")
                    for pallet in cached_exception_acks
                ]
                messages = [message for message in messages if message]
                return_message = (
                    messages[0]
                    if messages and all(message == messages[0] for message in messages)
                    else " or ".join(messages)
                )
            else:
                code = 0
                return_message = ""

            ret = ET.SubElement(root, "RETURN")
            ET.SubElement(ret, "RETURNCODE").text = "0" #str(code)
            ET.SubElement(ret, "RETURNMESSAGE").text = return_message

            return "JudgmentCompletionNotificationReply", ET.tostring(root, encoding="utf-8", short_empty_elements=False)
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"create_reply_w2005_xml failed [msg_aggeregation]\n{self.logger.get_slim_error_log()}", "system")
            raise


class cache_api:
    """Main system loop: receive data from Redis, update cache, run aggregator."""

    def __init__(self, influxdb_obj, mssql_obj=None):
        try:
            self.influxdb_obj = influxdb_obj
            self.mssql_obj = mssql_obj
            self.meas_map_obj = None
            self.cache = msg_cache(influxdb_obj)
            self.aggregator = msg_aggeregation(
                self.cache,
                influxdb_obj,
                mssql_obj,
            )
            self.logger = self.cache.logger
            self.logging = self.cache.logging
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"init failed [cache_api]\n{self.logger.get_slim_error_log()}", "system")

    def bind_meas_map(self, meas_map_obj) -> None:
        """Bind the owner of the Rack-to-SerialBoard mapping."""
        self.meas_map_obj = meas_map_obj
        self.aggregator.meas_map_obj = meas_map_obj

    def process_msg(self, meas_map_obj):
        """
        Aggregate message

        Args:
            None

        Returns:
            None
        """
        try:
            if callable(
                getattr(meas_map_obj, "delete_serial_board_id_entry", None)
            ):
                self.bind_meas_map(meas_map_obj)
            # Poll aggregator every cycle
            rack_id, msg_name, msg_xml = self.aggregator.process_ready(meas_map_obj)
            if msg_xml:
                return rack_id, msg_name, msg_xml
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"process_msg failed [cache_api]\n{self.logger.get_slim_error_log()}", "system")
        return None, None, None

    def register_request(
        self,
        rack_id: str,
        operation: str,
        request_info: dict[str, str],
        update_time: float | None = None,
    ) -> bool:
        """Record request metadata and its response deadline."""
        return self.cache.register_request(
            rack_id,
            operation,
            request_info,
            update_time,
        )

    def clear_rack_state(
        self,
        rack_id: str,
        meas_map_obj=None,
        clear_tasks: bool = False,
    ) -> bool:
        """Clear transient state for a Rack and optionally its Task rows.

        This is best-effort per backing store: one stale state source must
        not prevent the other sources from being invalidated. ``clear_tasks``
        is used after a failed W2002/W2003 operation; successful W2002 setup
        is allowed to keep its newly created Tasks.
        """
        success = True
        try:
            success = self.cache.clear_rack_state(rack_id) and success
        except Exception:
            success = False

        if meas_map_obj is not None:
            try:
                meas_map_obj.delete_serial_board_id_entry(rack_id)
            except Exception:
                success = False

        if self.mssql_obj is not None:
            if clear_tasks:
                clear_task_table = getattr(
                    self.mssql_obj,
                    "clear_task_table",
                    None,
                )
                if callable(clear_task_table):
                    try:
                        clear_task_table(rack_id=rack_id)
                    except Exception:
                        success = False

            delete_rack_status = getattr(
                self.mssql_obj,
                "delete_rack_status",
                None,
            )
            if callable(delete_rack_status):
                try:
                    delete_rack_status(self.mssql_obj, rack_id)
                except Exception:
                    success = False

        return success

    def handle_mpd_data(
        self,
        raw: str | None,
        rack_id: str | None = None,
        message_name: str | None = None,
        update_time: float | None = None,
        require_active_request: bool = False,
    ) -> bool:
        """
        Parse MPD JSON data and update cache.

        Args:
            raw: MPD response data
            rack_id: Rack ID
            message_name: Message name
            update_time: Timestamp

        Returns:
            True when all target cache entries are updated; otherwise False.
        """
        try:
            timestamp = update_time if update_time is not None else time.time()
            if raw:
                data = json.loads(raw)
                rack_id = data.get("StoreHouseID", {}).get("0", "")
                if not rack_id:
                    raise ValueError("Missing RackID")
                msg_name = message_name or data.get("MessageName", {}).get("0", "")
                if not msg_name:
                    raise ValueError(f"Missing Message Name | RID: R{rack_id}")
                pallet = data.get("PalletPosition", {}).get("0", "")
                if not pallet:
                    raise ValueError(f"Missing Pallet Position | RID: R{rack_id} | MSGName: {msg_name}")
                operation = self.map_message_to_operation(msg_name)
                if not operation:
                    raise ValueError(f"Missing operation | RID: R{rack_id} | MSGName: {msg_name} | PalletPosition: {pallet}")
                if (
                    require_active_request
                    and operation in ("W2002", "W2003")
                    and not self.cache.matches_active_request(
                        rack_id,
                        operation,
                        data,
                    )
                ):
                    # A timed-out/completed request has already produced its
                    # one CCS reply. Ignore late ACKs for aggregation purposes.
                    return True
                if not self.cache.update_cache(
                    rack_id,
                    operation,
                    pallet,
                    raw,
                    timestamp,
                    actual_response=(
                        require_active_request
                        and operation in ("W2002", "W2003")
                    ),
                ):
                    raise RuntimeError(
                        f"Failed to update cache | RID: R{rack_id} | "
                        f"Operation: {operation} | Pallet: {pallet}"
                    )
            else:
                operation = self.map_message_to_operation(message_name)

                if not rack_id:
                    raise ValueError("Missing RackID")
                msg_name = message_name
                if not msg_name:
                    raise ValueError(f"Missing Message Name | RID: R{rack_id}")
                if not operation:
                    raise ValueError(f"Missing operation | RID: R{rack_id} | MSGName: {msg_name}")
                updated_l = self.cache.update_cache(
                    rack_id,
                    operation,
                    "L",
                    raw,
                    timestamp,
                )
                updated_r = self.cache.update_cache(
                    rack_id,
                    operation,
                    "R",
                    raw,
                    timestamp,
                )
                if not (updated_l and updated_r):
                    raise RuntimeError(
                        f"Failed to update both cache entries | "
                        f"RID: R{rack_id} | Operation: {operation}"
                    )
            return True
        except ValueError as ex:
            self.influxdb_obj.write_log_influxdb(
                "ERROR",
                f"handle_mpd_data failed [cache_api]: {ex}",
                "system"
            )
            return False
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"handle_mpd_data failed [cache_api]\n{self.logger.get_slim_error_log()}", "system")
            return False

    def map_message_to_operation(self, msg: str) -> str:
        """
        Map MPD message name to operation code (W2002/W2003/W2004/W2005/W1001).

        Args:
            msg: Message name

        Returns:
            None
        """
        try:
            mapping = {
                "AlarmStopReport": "W1001",
                "ESPRequest": "W3001",
                "StoreHouseStatusRequest": "W2002",
                "StoreHouseStatusReply": "W2002",
                "StoreHouseStepCheckRequest": "W2003",
                "StoreHouseStepCheckReply": "W2003",
                "StoreHouseNGCheckRequest": "W2004",
                "StoreHouseNGCheckReply": "W2004",
                "JudgmentCompletionNotificationRequest": "W2005",
                "JudgmentCompletionNotificationReply": "W2005",
            }
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"map_message_to_operation failed [cache_api]\n{self.logger.get_slim_error_log()}", "system")
        return mapping.get(msg, "")

    def update_rack_status(self, raw: str):
        """
        Parse MPD JSON data and update rack status.

        Args:
            raw: Pallet monitor data

        Returns:
            None
        """
        try:
            data = json.loads(raw)

            rack_id = int(
                self.cache._normalize_rack_id(
                    data.get("StoreHouseID", {}).get("0", "")
                )
            )
            pallet_id = data.get("PalletID", {}).get("0", "")
            serialboard_id = data.get("SerialBoardID", {}).get("0", "")
            protectboard_id = data.get("ProtectBoardID", {}).get("0", "")
            status = int(data.get("ReturnCode", {}).get("0", 0))
            step = int(data.get("Step", {}).get("0", 0))
            stopstep = int(data.get("StopStep", {}).get("0", 0))
            raw_data = raw
            now_time = time.time()

            if data.get("PalletPosition", {}).get("0", "") == "L":
                self.cache.update_rack_info(
                    rack_id,
                    palletL=pallet_id,
                    serialboardL=serialboard_id,
                    protectboardL=protectboard_id,
                    raw_dataL=raw_data,
                    statusL=status,
                    stepL=step,
                    timeL=now_time,
                    stopstep=stopstep,
                )
            elif data.get("PalletPosition", {}).get("0", "") == "R":
                self.cache.update_rack_info(
                    rack_id,
                    palletR=pallet_id,
                    serialboardR=serialboard_id,
                    protectboardR=protectboard_id,
                    raw_dataR=raw_data,
                    statusR=status,
                    stepR=step,
                    timeR=now_time,
                    stopstep=stopstep,
                )
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"update_rack_status failed [cache_api]\n{self.logger.get_slim_error_log()}", "system")

    def handle_rack_status(self, rack_id: int, timeout: int = 10) -> bool:
        """
        Map the latest W3001 rack status to the W2004 response cache.
        Missing or expired pallet status is mapped to NoResponse.

        Args:
            rack_id: Rack ID.
            timeout: Maximum valid age of W3001 status in seconds.

        Returns:
            True if the W2004 response cache is created; otherwise False.
        """
        try:
            rack_info = self.cache.get_rack_info(rack_id)
            current_time = time.time()
            operation = "W2004"
            no_response = self.cache.build_pallet_json(3)

            # No W3001 data exists for this rack.
            if not rack_info:
                updated_l = self.cache.update_cache(
                    rack_id=str(rack_id),
                    operation=operation,
                    pallet="L",
                    data=no_response,
                    update_time=current_time,
                )
                updated_r = self.cache.update_cache(
                    rack_id=str(rack_id),
                    operation=operation,
                    pallet="R",
                    data=no_response,
                    update_time=current_time,
                )
                if not (updated_l and updated_r):
                    raise RuntimeError(
                        f"Failed to create W2004 NoResponse cache | "
                        f"RID: R{rack_id}"
                    )
                return True

            raw_data_l = rack_info.get("raw_dataL")
            raw_data_r = rack_info.get("raw_dataR")
            time_l = rack_info.get("timeL")
            time_r = rack_info.get("timeR")

            # W3001 left-pallet status is valid only when data and timestamp exist
            # and the status has not expired.
            left_valid = (
                raw_data_l is not None
                and time_l is not None
                and current_time - float(time_l) <= timeout
            )

            if left_valid:
                updated_l = self.cache.update_cache(
                    rack_id=str(rack_id),
                    operation=operation,
                    pallet="L",
                    data=raw_data_l,
                    update_time=float(time_l),
                )
            else:
                # Keep the original W3001 timestamp when available.
                # If W3001 never existed, use the W2004 request time.
                updated_l = self.cache.update_cache(
                    rack_id=str(rack_id),
                    operation=operation,
                    pallet="L",
                    data=no_response,
                    update_time=(
                        float(time_l)
                        if time_l is not None
                        else current_time
                    ),
                )

            if not updated_l:
                raise RuntimeError(
                    f"Failed to create W2004 left cache | RID: R{rack_id}"
                )

            # W3001 right-pallet status is valid only when data and timestamp exist
            # and the status has not expired.
            right_valid = (
                raw_data_r is not None
                and time_r is not None
                and current_time - float(time_r) <= timeout
            )

            if right_valid:
                updated_r = self.cache.update_cache(
                    rack_id=str(rack_id),
                    operation=operation,
                    pallet="R",
                    data=raw_data_r,
                    update_time=float(time_r),
                )
            else:
                # Keep the original W3001 timestamp when available.
                # If W3001 never existed, use the W2004 request time.
                updated_r = self.cache.update_cache(
                    rack_id=str(rack_id),
                    operation=operation,
                    pallet="R",
                    data=no_response,
                    update_time=(
                        float(time_r)
                        if time_r is not None
                        else current_time
                    ),
                )

            if not updated_r:
                raise RuntimeError(
                    f"Failed to create W2004 right cache | RID: R{rack_id}"
                )

            return True

        except Exception:
            self.influxdb_obj.write_log_influxdb(
                "ERROR",
                (
                    "handle_rack_status failed [cache_api]\n"
                    f"{self.logger.get_slim_error_log()}"
                ),
                "system",
            )
            return False
    
    def handle_rack_stop(self, rack_id) -> bool:
        """
        Stop Rack

        Args:
            rack_id: Rack ID

        Returns:
            True when the stop response cache is prepared; otherwise False.
        """
        try:
            rack_info = self.cache.get_rack_info(rack_id)
            if rack_info:
                updated_l = self.handle_mpd_data(
                    raw=rack_info.get("raw_dataL"),
                    rack_id=str(rack_id),
                    message_name="JudgmentCompletionNotificationRequest",
                    update_time=time.time(),
                )
                updated_r = self.handle_mpd_data(
                    raw=rack_info.get("raw_dataR"),
                    rack_id=str(rack_id),
                    message_name="JudgmentCompletionNotificationRequest",
                    update_time=time.time(),
                )
                if not (updated_l and updated_r):
                    raise RuntimeError(
                        f"Failed to prepare W2005 response cache | RID: R{rack_id}"
                    )
            return True
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"handle_rack_stop failed [cache_api]\n{self.logger.get_slim_error_log()}", "system")
            return False

    def get_rack_info(self, rack_id: int) -> RackInfo | None:
        """
        Get rack info by rack_id.

        Args:
            rack_id: Rack ID

        Returns:
            None
        """
        try:
            return self.cache.get_rack_info(rack_id)
        except Exception:
            self.influxdb_obj.write_log_influxdb("ERROR", f"get_rack_info failed [cache_api]\n{self.logger.get_slim_error_log()}", "system")
        return None
