from __future__ import annotations

import json
import unittest

from scripts.validate_log import validate_lines, validate_store_lines


class ValidateLogTests(unittest.TestCase):
    def test_accepts_complete_non_overlapping_events(self) -> None:
        lines = [
            "ENTER sync=sync1 client=client1 request=req1 "
            "time=2026-06-29T00:00:00+00:00",
            "EXIT sync=sync1 client=client1 request=req1 "
            "time=2026-06-29T00:00:01+00:00",
        ]

        enters, exits, violations = validate_lines(lines)

        self.assertEqual((enters, exits), (1, 1))
        self.assertEqual(violations, [])

    def test_rejects_overlapping_access(self) -> None:
        lines = [
            "ENTER sync=sync1 client=client1 request=req1 "
            "time=2026-06-29T00:00:00+00:00",
            "ENTER sync=sync2 client=client2 request=req2 "
            "time=2026-06-29T00:00:01+00:00",
        ]

        _enters, _exits, violations = validate_lines(lines)

        self.assertTrue(any("recurso está ocupado" in item for item in violations))

    def test_rejects_mismatched_exit(self) -> None:
        lines = [
            "ENTER sync=sync1 client=client1 request=req1 "
            "time=2026-06-29T00:00:00+00:00",
            "EXIT sync=sync2 client=client2 request=req2 "
            "time=2026-06-29T00:00:01+00:00",
        ]

        _enters, _exits, violations = validate_lines(lines)

        self.assertTrue(any("não corresponde" in item for item in violations))

    def test_rejects_incomplete_access(self) -> None:
        lines = [
            "ENTER sync=sync1 client=client1 request=req1 "
            "time=2026-06-29T00:00:00+00:00"
        ]

        _enters, _exits, violations = validate_lines(lines)

        self.assertTrue(any("sem EXIT" in item for item in violations))

    def test_rejects_malformed_line(self) -> None:
        _enters, _exits, violations = validate_lines(["invalid"])

        self.assertEqual(len(violations), 1)


class ValidateStoreLogTests(unittest.TestCase):
    @staticmethod
    def event(
        event: str,
        *,
        node_id: str,
        role: str,
        request_id: str = "req-1",
        status: str = "success",
        source: str = "",
        target: str = "",
        version: int = 1,
        value: object = "value",
        **extra: object,
    ) -> str:
        return json.dumps(
            {
                "timestamp": "2026-07-26T00:00:00+00:00",
                "node_id": node_id,
                "role": role,
                "request_id": request_id,
                "event": event,
                "key": "R",
                "value": value,
                "version": version,
                "status": status,
                "source": source,
                "target": target,
                "error": "",
                **extra,
            }
        )

    def valid_write(self) -> list[str]:
        return [
            self.event(
                "W1",
                node_id="sync1",
                role="SYNC",
                status="sent",
                source="sync1",
                target="store-2",
                version=0,
            ),
            self.event(
                "W2",
                node_id="store-2",
                role="BACKUP",
                status="forwarded",
                source="store-2",
                target="store-1",
                version=0,
            ),
            *[
                self.event(
                    "APPLY",
                    node_id=store_id,
                    role="PRIMARY" if store_id == "store-1" else "BACKUP",
                    status="applied",
                    source="store-1",
                    target=store_id,
                )
                for store_id in ("store-1", "store-2", "store-3")
            ],
            self.event(
                "W4",
                node_id="store-1",
                role="PRIMARY",
                status="accepted",
                source="store-2",
                target="store-1",
            ),
            self.event(
                "W4",
                node_id="store-1",
                role="PRIMARY",
                status="accepted",
                source="store-3",
                target="store-1",
            ),
            self.event(
                "W5",
                node_id="store-1",
                role="PRIMARY",
                source="store-1",
                target="sync1",
                acked_backups=["store-2", "store-3"],
                missing_backups=[],
            ),
        ]

    def test_accepts_complete_store_protocol_and_equal_replicas(self) -> None:
        report = validate_store_lines(self.valid_write())

        self.assertEqual(report.violations, [])
        self.assertEqual(report.successful_writes, 1)
        self.assertEqual(
            report.final_versions,
            {"store-1": 1, "store-2": 1, "store-3": 1},
        )

    def test_rejects_w5_success_without_both_w4(self) -> None:
        lines = [
            line
            for line in self.valid_write()
            if not ('"event": "W4"' in line and '"source": "store-3"' in line)
        ]

        report = validate_store_lines(lines)

        self.assertTrue(
            any("sem W4 aceito" in violation for violation in report.violations)
        )

    def test_rejects_duplicate_application_in_same_node(self) -> None:
        lines = self.valid_write()
        lines.insert(
            4,
            self.event(
                "APPLY",
                node_id="store-2",
                role="BACKUP",
                status="applied",
                source="store-1",
                target="store-2",
            ),
        )

        report = validate_store_lines(lines)

        self.assertTrue(
            any("idempotência violada" in item for item in report.violations)
        )

    def test_partial_write_is_reported_and_sync_release_proves_progress(self) -> None:
        lines = [
            self.event(
                "W1",
                node_id="sync1",
                role="SYNC",
                status="sent",
                source="sync1",
                target="store-1",
                version=0,
            ),
            self.event(
                "W5",
                node_id="store-1",
                role="PRIMARY",
                status="timeout",
                source="store-1",
                target="sync1",
                acked_backups=["store-2"],
                missing_backups=["store-3"],
            ),
            self.event(
                "W5",
                node_id="sync1",
                role="SYNC",
                status="timeout",
                source="store-1",
                target="sync1",
            ),
            self.event(
                "SYNC_RELEASE",
                node_id="sync1",
                role="SYNC",
                status="success",
                source="sync1",
                target="R/topic",
            ),
        ]

        report = validate_store_lines(lines)

        self.assertEqual(report.violations, [])
        self.assertEqual(report.partial_writes, 1)
        self.assertEqual(len(report.warnings), 1)

    def test_rejects_timeout_without_sync_release(self) -> None:
        report = validate_store_lines(
            [
                self.event(
                    "timeout",
                    node_id="sync1",
                    role="SYNC",
                    status="timeout",
                    source="sync1",
                    target="store-1",
                )
            ]
        )

        self.assertTrue(
            any("possível retenção" in item for item in report.violations)
        )


if __name__ == "__main__":
    unittest.main()
