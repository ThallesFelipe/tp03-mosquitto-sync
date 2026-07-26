from __future__ import annotations

import unittest

from scripts.validate_log import validate_lines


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


if __name__ == "__main__":
    unittest.main()
