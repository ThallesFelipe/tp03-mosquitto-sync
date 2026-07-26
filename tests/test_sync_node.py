from __future__ import annotations

import json
import unittest

from pydantic import ValidationError

from sync.sync_node import ClientRequest, decode_message, request_key


class SyncNodeTests(unittest.TestCase):
    def test_decode_valid_message(self) -> None:
        payload = json.dumps(
            {
                "type": "ACQUIRE",
                "sync_id": "sync1",
                "client_id": "client1",
                "request_id": "request1",
                "timestamp": 1,
            }
        ).encode()

        message = decode_message(payload)

        self.assertEqual(message["type"], "ACQUIRE")
        self.assertEqual(request_key(message), ("sync1", "request1"))

    def test_decode_rejects_invalid_payloads(self) -> None:
        invalid_payloads = (
            b"not-json",
            b"[]",
            b'{"type":"UNKNOWN"}',
            json.dumps(
                {
                    "type": "ACQUIRE",
                    "sync_id": "sync1",
                    "client_id": "client1",
                    "request_id": "request1",
                    "timestamp": True,
                }
            ).encode(),
        )

        for payload in invalid_payloads:
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                decode_message(payload)

    def test_request_key_includes_sync_id(self) -> None:
        first = decode_message(
            b'{"type":"ACQUIRE","sync_id":"sync1","client_id":"client",'
            b'"request_id":"same","timestamp":1}'
        )
        second = decode_message(
            b'{"type":"ACQUIRE","sync_id":"sync2","client_id":"client",'
            b'"request_id":"same","timestamp":1}'
        )

        self.assertNotEqual(request_key(first), request_key(second))

    def test_client_request_strips_identifiers(self) -> None:
        request = ClientRequest(
            client_id=" client1 ", request_id=" request1 ", timestamp=1
        )

        self.assertEqual(request.client_id, "client1")
        self.assertEqual(request.request_id, "request1")

    def test_client_request_rejects_non_positive_timestamp(self) -> None:
        with self.assertRaises(ValidationError):
            ClientRequest(client_id="client1", request_id="request1", timestamp=0)


if __name__ == "__main__":
    unittest.main()
