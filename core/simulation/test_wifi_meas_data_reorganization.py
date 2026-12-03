"""Focused tests for Wi-Fi measurement data reorganization."""

import unittest
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

CORE_ROOT = str(Path(__file__).resolve().parents[1])
if CORE_ROOT not in sys.path:
    sys.path.insert(0, CORE_ROOT)

from balps.meas_map_mgr import meas_map_api  # noqa: E402
from protocol.wifi.meas import meas_api  # noqa: E402


class _Logger:
    def get_slim_error_log(self):
        return ""


class _Influx:
    def write_log_influxdb(self, *_args, **_kwargs):
        pass


def _measurement(threshold):
    measurement = object.__new__(meas_api)
    measurement.config_map = {
        "PalletPosition": {"0": "L"},
        "Cell_Delta_Wire_Voltage": {"0": threshold},
    }
    measurement.db_out = [{"field": [f"field_{index}" for index in range(41)]}]
    measurement.influxdb_obj = _Influx()
    measurement.logger = _Logger()
    measurement.sbid = "C00036"
    return measurement


def _measurement_data(wire_voltages):
    return {
        "TimerT1s": {"0": 0},
        "SerialBoardID": {"0": "C00036"},
        "ReturnCode": {"0": 0},
        "WireVolt": {
            str(index): value
            for index, value in enumerate(wire_voltages)
        },
    }


class WifiMeasDataReorganizationTest(unittest.TestCase):
    def test_blank_wire_voltage_threshold_disables_alarm_without_aborting_data(self):
        parser = object.__new__(meas_map_api)
        parser.protect_params = {"Cell_Delta_Wire_Voltage": 1}
        parsed_params = parser.parse_protect_params(
            ET.fromstring(
                "<RecipeStep><Cell_Delta_Wire_Voltage /></RecipeStep>"
            )
        )
        measurement = _measurement(parsed_params["Cell_Delta_Wire_Voltage"])

        result = measurement.data_reorganization(
            {"StoreHouseID": 1, "QRCodeID": "Q1"},
            _measurement_data([1000, 1000, 1000, 1000, 1000]),
            1,
            {},
            [],
        )

        self.assertEqual("OK", result["field_12"])

    def test_numeric_wire_voltage_threshold_keeps_alarm_comparison(self):
        measurement = _measurement("1000")

        result = measurement.data_reorganization(
            {"StoreHouseID": 1, "QRCodeID": "Q1"},
            _measurement_data([1000, 1000, 1000, 1000, 1000]),
            1,
            {},
            [],
        )

        self.assertEqual(
            "[CH1|CH2|CH3|CH4|CH5|CH6 NG]",
            result["field_12"],
        )
