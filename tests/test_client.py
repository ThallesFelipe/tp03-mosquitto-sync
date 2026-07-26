from __future__ import annotations

import unittest

from client.client import health_url


class ClientTests(unittest.TestCase):
    def test_health_url_replaces_request_endpoint(self) -> None:
        self.assertEqual(
            health_url("http://sync1:8000/request"),
            "http://sync1:8000/health",
        )

    def test_health_url_removes_query_and_fragment(self) -> None:
        self.assertEqual(
            health_url("http://sync1:8000/api/request?x=1#fragment"),
            "http://sync1:8000/api/health",
        )


if __name__ == "__main__":
    unittest.main()
