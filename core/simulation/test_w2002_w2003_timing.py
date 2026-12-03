"""Unit tests for W2002/W2003 end-to-end response timing."""

from __future__ import annotations

import inspect
import json
import sys
import unittest
import xml.etree.ElementTree as ET  # noqa: S405
from pathlib import Path
from unittest.mock import patch

CORE_ROOT = Path(__file__).resolve().parents[1]
if str(CORE_ROOT) not in sys.path:
    sys.path.insert(0, str(CORE_ROOT))

from balps.message_api import message_api  # noqa: E402
from balps.system_cache import msg_aggeregation, msg_cache  # noqa: E402


class LogSink:
    def __init__(self):
        self.messages = []
        self.events = []

    def write_log_influxdb(self, level, message, _tag="system"):
        self.messages.append((level, str(message)))
        self.events.append(("log", str(message)))

    def write_msg_influxdb(self, *_args, **_kwargs):
        return None


class Logger:
    def __init__(self):
        self.infos = []

    def info(self, message):
        self.infos.append(str(message))

    def debug(self, _message):
        return None

    def get_slim_error_log(self):
        return ""


class SimpleSocket:
    def __init__(self, events):
        self.events = events

    def sendall(self, _payload):
        self.events.append(("send", "ccs"))


def response_xml(reply_name, result):
    return (
        f"<MESSAGE><HEADER><MESSAGENAME>{reply_name}</MESSAGENAME>"
        "<TRANSACTIONID>T-2002</TRANSACTIONID></HEADER>"
        "<BODY><TRX_ID>X-2002</TRX_ID><StoreHouseID>7</StoreHouseID>"
        "</BODY><RETURN><RETURNCODE>0</RETURNCODE>"
        f"<RETURNMESSAGE>{result}</RETURNMESSAGE></RETURN></MESSAGE>"
    ).encode("utf-8")


class W2002W2003TimingTests(unittest.TestCase):
    @staticmethod
    def make_w2002_cache(left=None, right=None, request_time=100.0):
        cache = object.__new__(msg_cache)
        cache.cache = {
            "7": {
                "W2002": {
                    "palletL": left,
                    "palletR": right,
                    "timeL": None,
                    "timeR": None,
                    "request_time": request_time,
                    "request_info": {
                        "TransactionID": "T-2002",
                        "TrxID": "X-2002",
                        "SerialBoardID_L": "C00001",
                        "SerialBoardID_R": "C00002",
                    },
                }
            }
        }
        cache.influxdb_obj = LogSink()
        cache.logger = Logger()
        cache.logging = cache.logger
        return cache

    @staticmethod
    def w2002_response():
        return (
            '{"MessageName":{"0":"StoreHouseStatusRequest"},'
            '"ReturnCode":{"0":0},"ReturnMessage":{"0":""}}'
        )

    def test_tracks_reply_send_time_without_logging_rack_wait_as_task_latency(self):
        cases = (
            (
                "StoreHouseStatusRequest",
                "StoreHouseStatusReply",
                "W2002",
                ["C00001", "C00002"],
            ),
            (
                "StoreHouseStepCheckRequest",
                "StoreHouseStepCheckReply",
                "W2003",
                ["C00003", "C00004"],
            ),
        )

        for request_name, reply_name, operation, task_names in cases:
            with self.subTest(operation=operation):
                api = object.__new__(message_api)
                api.operation_started_at = {}
                api.logging = Logger()
                api.influxdb_obj = LogSink()
                api.logger = api.logging
                api.socket = SimpleSocket(api.influxdb_obj.events)
                api._log_non_ok_response = lambda *_args: None
                api.reformat_xml_grouped = lambda *_args: ""
                api._track_operation_start(
                    request_name,
                    "T-2002",
                    "X-2002",
                    10.0,
                    task_names,
                )

                with patch(
                    "balps.message_api.time.perf_counter",
                    return_value=14.105,
                ):
                    api.send_request(
                        reply_name,
                        response_xml(reply_name, "Left and Right Pallet No Response"),
                        "system",
                        "7",
                    )

                self.assertEqual([], api.logging.infos)
                self.assertFalse(
                    any(
                        "RackReplyLatency" in message
                        for _level, message in api.influxdb_obj.messages
                    )
                )
                timing = api.operation_started_at[
                    (reply_name, "T-2002", "X-2002")
                ]
                self.assertEqual(14.105, timing["reply_sent_monotonic"])

    def test_w2002_timeout_uses_configured_response_wait_period(self):
        cache = self.make_w2002_cache()
        with patch("balps.system_cache.time.time", return_value=107.49):
            self.assertEqual(
                [],
                cache.get_ready_operations_cache(response_wait_period=7.5),
            )

        with patch("balps.system_cache.time.time", return_value=107.5):
            ready = cache.get_ready_operations_cache(response_wait_period=7.5)

        self.assertEqual(1, len(ready))
        fields = ready[0][2]
        left = json.loads(fields["palletL"])
        right = json.loads(fields["palletR"])
        self.assertEqual(3, left["ReturnCode"]["0"])
        self.assertEqual("NoResponse", left["ReturnMessage"]["0"])
        self.assertEqual(3, right["ReturnCode"]["0"])
        self.assertEqual("NoResponse", right["ReturnMessage"]["0"])

        aggregator = msg_aggeregation(cache, cache.influxdb_obj)
        _message_name, reply_xml = aggregator.create_reply_w2002_xml(
            "7",
            fields,
            None,
        )
        self.assertEqual(
            "Left and Right Pallet No Response",
            ET.fromstring(reply_xml).findtext("./RETURN/RETURNMESSAGE"),
        )

    def test_w2002_late_responses_do_not_bypass_deadline(self):
        response = self.w2002_response()
        cache = self.make_w2002_cache(left=response, right=response)
        fields = cache.cache["7"]["W2002"]
        fields["timeL"] = 105.01
        fields["timeR"] = 106.0

        with patch("balps.system_cache.time.time", return_value=107.0):
            ready = cache.get_ready_operations_cache(response_wait_period=5.0)

        self.assertEqual(1, len(ready))
        for pallet_key in ("palletL", "palletR"):
            payload = json.loads(ready[0][2][pallet_key])
            self.assertEqual(3, payload["ReturnCode"]["0"])
            self.assertEqual("NoResponse", payload["ReturnMessage"]["0"])

    def test_w2002_deadline_marks_only_the_missing_pallet(self):
        cache = self.make_w2002_cache(left=self.w2002_response())
        fields = cache.cache["7"]["W2002"]
        fields["timeL"] = 104.0

        with patch("balps.system_cache.time.time", return_value=105.0):
            ready = cache.get_ready_operations_cache(response_wait_period=5.0)

        self.assertEqual(1, len(ready))
        fields = ready[0][2]
        self.assertEqual(0, json.loads(fields["palletL"])["ReturnCode"]["0"])
        self.assertEqual(3, json.loads(fields["palletR"])["ReturnCode"]["0"])

        aggregator = msg_aggeregation(cache, cache.influxdb_obj)
        _message_name, reply_xml = aggregator.create_reply_w2002_xml(
            "7",
            fields,
            None,
        )
        self.assertEqual(
            "Right Pallet No Response",
            ET.fromstring(reply_xml).findtext("./RETURN/RETURNMESSAGE"),
        )

    def test_existing_aggregation_wait_settings_are_unchanged(self):
        self.assertEqual(10.0, msg_cache.W2003_RESPONSE_TIMEOUT_SECONDS)
        self.assertEqual(
            10.0,
            inspect.signature(
                msg_cache.get_ready_operations_cache
            ).parameters["response_wait_period"].default,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
