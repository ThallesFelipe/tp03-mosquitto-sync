from __future__ import annotations

import json
import unittest
from unittest.mock import patch

from fastapi import HTTPException
from pydantic import ValidationError

import sync.sync_node as sync_node
from sync.sync_node import (
    ClientRequest,
    StoreOperationError,
    StoreResponse,
    decode_message,
    decode_store_response,
    request_key,
)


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

    def test_decode_store_response_requires_correlated_fields(self) -> None:
        response = decode_store_response(
            json.dumps(
                {
                    "request_id": "store-request",
                    "operation": "write",
                    "event": "W5",
                    "key": "R",
                    "value": "value",
                    "version": 3,
                    "status": "success",
                    "source_store_id": "store-1",
                    "origin_sync_id": "sync1",
                    "timestamp": "2026-07-26T00:00:00+00:00",
                }
            ).encode()
        )

        self.assertEqual(response["request_id"], "store-request")
        self.assertEqual(response["version"], 3)

    def test_round_robin_selection_reaches_all_stores(self) -> None:
        with (
            patch.object(sync_node, "SYNC_ID", "sync1"),
            patch.object(sync_node, "STORE_TARGET", "round-robin"),
        ):
            sync_node.store_target_counter = 0

            targets = [sync_node.next_store_target() for _item in range(3)]

        self.assertEqual(targets, ["store-1", "store-2", "store-3"])

    def test_random_selection_chooses_from_available_stores(self) -> None:
        with (
            patch.object(sync_node, "STORE_TARGET", "random"),
            patch.object(
                sync_node.random,
                "choice",
                return_value="store-2",
            ) as choice_mock,
        ):
            target = sync_node.next_store_target()

        self.assertEqual(target, "store-2")
        choice_mock.assert_called_once_with(sync_node.STORE_IDS)

    def test_fixed_store_target_bypasses_random_selection(self) -> None:
        with (
            patch.object(sync_node, "STORE_TARGET", "store-3"),
            patch.object(sync_node.random, "choice") as choice_mock,
        ):
            target = sync_node.next_store_target()

        self.assertEqual(target, "store-3")
        choice_mock.assert_not_called()

    def test_store_timeout_still_exits_and_releases_critical_section(self) -> None:
        request = ClientRequest(client_id="client1", request_id="req1", timestamp=1)
        published: list[dict[str, object]] = []
        resource_lines: list[str] = []
        structured_events: list[str] = []

        def capture_publish(message: dict[str, object]) -> None:
            published.append(dict(message))

        def fail_store(**_kwargs: object) -> None:
            raise StoreOperationError("timeout controlado", timed_out=True)

        def capture_event(event: str, **_fields: object) -> None:
            structured_events.append(event)

        with (
            patch.object(sync_node, "publish_message", capture_publish),
            patch.object(sync_node, "wait_until_queue_head", return_value=True),
            patch.object(sync_node, "write_to_store", fail_store),
            patch.object(sync_node, "write_resource_line", resource_lines.append),
            patch.object(sync_node, "write_store_event", capture_event),
            patch.object(sync_node, "next_store_target", return_value="store-1"),
            self.assertRaises(HTTPException) as raised,
        ):
            sync_node.request_access(request)

        self.assertEqual(raised.exception.status_code, 504)
        self.assertEqual(
            [message["type"] for message in published],
            ["ACQUIRE", "RELEASE"],
        )
        self.assertEqual(
            [line.split(maxsplit=1)[0] for line in resource_lines],
            ["ENTER", "EXIT"],
        )
        self.assertIn("SYNC_RELEASE", structured_events)

    def test_retry_reuses_request_id_for_idempotency(self) -> None:
        response = StoreResponse(
            request_id="stable-request",
            operation="write",
            event="W5",
            key="R",
            value="value",
            version=1,
            status="success",
            source_store_id="store-1",
            origin_sync_id="sync1",
            timestamp="2026-07-26T00:00:00+00:00",
        )
        with (
            patch.object(sync_node, "STORE_MAX_RETRIES", 1),
            patch.object(
                sync_node,
                "wait_for_store_response",
                side_effect=[None, response],
            ) as wait_mock,
            patch.object(sync_node, "write_store_event"),
        ):
            result = sync_node.write_to_store(
                request_id="stable-request",
                client_id="client1",
                target_store_id="store-2",
            )

        sent_messages = [
            call.args[2] for call in wait_mock.call_args_list
        ]
        self.assertEqual(result["status"], "success")
        self.assertEqual(
            [message["request_id"] for message in sent_messages],
            ["stable-request", "stable-request"],
        )
        self.assertEqual(
            [message["attempt"] for message in sent_messages],
            [1, 2],
        )


if __name__ == "__main__":
    unittest.main()
