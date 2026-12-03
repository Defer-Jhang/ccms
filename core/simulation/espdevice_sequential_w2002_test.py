"""Probe real CCMS W2002 startup with the legacy ESPDevice process.

This probe deliberately does not create ``ESPDeviceSimulator`` instances.
Start ``ESPDevice.py`` separately, start the real ``ccms.py`` separately, and
then run this script.  It sends one length-prefixed XML W2002 frame at a time
and waits for the matching reply before sending the next rack.  That makes it
possible to compare the legacy ESPDevice path with the in-process MPD
simulator without also changing the CCS workload shape.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
import uuid
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
CORE_ROOT = REPO_ROOT / "core"
SIMULATION_ROOT = CORE_ROOT / "simulation"
for import_path in (str(CORE_ROOT), str(SIMULATION_ROOT)):
    if import_path not in sys.path:
        sys.path.insert(0, import_path)

from ccms_e2e_performance_test import CCSChannel, MappingModel, iso_time, utc_now


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sequential W2002 probe using a separately started ESPDevice.py"
    )
    parser.add_argument("--rack-count", type=int, default=1)
    parser.add_argument("--mapping", default=str(CORE_ROOT / "db" / "ServerMap.csv"))
    parser.add_argument("--ccs-host", default="127.0.0.1")
    parser.add_argument("--ccs-port", type=int, default=12345)
    parser.add_argument("--command-timeout-seconds", type=float, default=90.0)
    parser.add_argument("--ccs-ready-timeout-seconds", type=float, default=60.0)
    parser.add_argument(
        "--output-dir",
        default=str(REPO_ROOT / "artifacts" / "performance" / "espdevice_probe"),
    )
    parser.add_argument("--run-id", default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    mapping = MappingModel(Path(args.mapping).resolve())
    if args.rack_count <= 0 or args.rack_count > len(mapping.storehouses):
        raise SystemExit(
            f"--rack-count must be between 1 and {len(mapping.storehouses)}"
        )

    storehouses = mapping.storehouses[: args.rack_count]
    builder = mapping.xml_builder()
    channel = CCSChannel(args.ccs_host, args.ccs_port)
    output_dir = Path(args.output_dir).resolve()
    run_id = args.run_id or utc_now().strftime("%Y%m%dT%H%M%SZ")
    evidence_dir = output_dir / run_id
    evidence_dir.mkdir(parents=True, exist_ok=True)

    samples: list[dict] = []
    errors: list[str] = []
    run_start = utc_now()
    try:
        channel.start()
        channel.wait_connected(
            args.ccs_ready_timeout_seconds,
            progress_callback=lambda message: print(message, flush=True),
        )
        for index, storehouse_id in enumerate(storehouses, start=1):
            transaction_id = (
                f"ESP-W2002-{storehouse_id}-{uuid.uuid4().hex[:12]}"
            )
            trx_id = f"ESP-TRX-{uuid.uuid4().hex[:12]}"
            payload = builder.create_request_w2002_xml(
                "StoreHouseStatusRequest",
                transaction_id,
                trx_id,
                storehouse_id,
            )
            started = time.perf_counter_ns()
            start_wall = utc_now()
            try:
                after_sequence = channel.send(payload)
                frame = channel.wait_for(
                    {"StoreHouseStatusReply"},
                    after_sequence=after_sequence,
                    timeout=args.command_timeout_seconds,
                    transaction_id=transaction_id,
                )
                latency_ms = round(
                    (frame.monotonic_ns - started) / 1_000_000,
                    6,
                )
                success = frame.return_code in ("", "0")
                sample = {
                    "operation": "W2002",
                    "storehouse_id": storehouse_id,
                    "transaction_id": transaction_id,
                    "start_wall_time": iso_time(start_wall),
                    "end_wall_time": frame.wall_time,
                    "latency_ms": latency_ms,
                    "success": success,
                    "return_code": frame.return_code,
                    "return_message": "",
                }
                try:
                    root = __import__("xml.etree.ElementTree", fromlist=["ElementTree"]).fromstring(frame.payload)
                    sample["return_message"] = root.findtext(
                        "./RETURN/RETURNMESSAGE"
                    ) or ""
                except Exception as exc:  # pragma: no cover - diagnostic only
                    sample["return_message_parse_error"] = str(exc)
                if not success:
                    errors.append(
                        f"StoreHouse {storehouse_id}: "
                        f"return_code={frame.return_code} "
                        f"message={sample['return_message']}"
                    )
            except Exception as exc:  # pragma: no cover - external diagnostic
                sample = {
                    "operation": "W2002",
                    "storehouse_id": storehouse_id,
                    "transaction_id": transaction_id,
                    "start_wall_time": iso_time(start_wall),
                    "end_wall_time": iso_time(utc_now()),
                    "latency_ms": round(
                        (time.perf_counter_ns() - started) / 1_000_000,
                        6,
                    ),
                    "success": False,
                    "return_code": "",
                    "return_message": "",
                    "error": str(exc),
                }
                errors.append(f"StoreHouse {storehouse_id}: {exc}")
            samples.append(sample)
            print(
                f"[{index}/{len(storehouses)}] StoreHouse {storehouse_id} "
                f"success={sample['success']} "
                f"code={sample.get('return_code', '')} "
                f"latency_ms={sample['latency_ms']}",
                flush=True,
            )
    finally:
        run_end = utc_now()
        for frame in channel.frames:
            with (evidence_dir / "ccs_frames.jsonl").open(
                "a", encoding="utf-8"
            ) as handle:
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
        channel.close()

        with (evidence_dir / "samples.csv").open(
            "w", newline="", encoding="utf-8"
        ) as handle:
            fieldnames = sorted({key for sample in samples for key in sample})
            writer = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(samples)

        latencies = [
            sample["latency_ms"]
            for sample in samples
            if sample.get("latency_ms") is not None
        ]
        summary = {
            "status": "PASS" if not errors else "FAIL",
            "mode": "legacy ESPDevice.py",
            "storehouses": storehouses,
            "rack_count": len(storehouses),
            "w2002_count": len(samples),
            "w2002_success": sum(1 for sample in samples if sample["success"]),
            "w2002_errors": sum(1 for sample in samples if not sample["success"]),
            "latency_ms_min": min(latencies) if latencies else None,
            "latency_ms_max": max(latencies) if latencies else None,
            "run_start": iso_time(run_start),
            "run_end": iso_time(run_end),
            "errors": errors,
            "evidence_dir": str(evidence_dir),
        }
        (evidence_dir / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        (evidence_dir / "report.md").write_text(
            "\n".join(
                [
                    "# ESPDevice Sequential W2002 Probe",
                    "",
                    f"- Status: `{summary['status']}`",
                    f"- Racks: `{summary['rack_count']}`",
                    f"- W2002 success/error: `{summary['w2002_success']}/{summary['w2002_errors']}`",
                    f"- Latency min/max: `{summary['latency_ms_min']}` / `{summary['latency_ms_max']}` ms",
                    "",
                    "This probe uses the real CCMS XML socket and the separately started legacy `ESPDevice.py`.",
                    "",
                    "## Errors",
                    "",
                    *[f"- {error}" for error in errors],
                    "",
                ]
            ),
            encoding="utf-8",
        )
        print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)

    return 0 if not errors else 2


if __name__ == "__main__":
    raise SystemExit(main())
