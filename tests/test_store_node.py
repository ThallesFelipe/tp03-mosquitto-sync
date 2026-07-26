from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import NoReturn

from store.store_node import (
    EventLogger,
    FaultInjector,
    JsonState,
    Message,
    StoreNode,
    ack_topic,
    replication_topic,
    request_topic,
    response_topic,
)


class SimulatedCrash(RuntimeError):
    pass


class InMemoryCluster:
    def __init__(
        self,
        directory: Path,
        *,
        store2_fault: FaultInjector | None = None,
        store3_fault: FaultInjector | None = None,
        primary_fault: FaultInjector | None = None,
        timeout: float = 0.02,
    ) -> None:
        self.directory = directory
        self.nodes: dict[str, StoreNode] = {}
        self.responses: list[Message] = []
        self.publications: list[tuple[str, Message]] = []
        self.available = {"store-1", "store-2", "store-3"}

        configs = (
            ("store-1", "PRIMARY", primary_fault),
            ("store-2", "BACKUP", store2_fault),
            ("store-3", "BACKUP", store3_fault),
        )
        for node_id, role, fault in configs:
            node_directory = directory / node_id
            logger = EventLogger(
                node_id,
                role,
                node_directory / "events.jsonl",
                directory / "aggregate.jsonl",
                echo=False,
            )
            self.nodes[node_id] = StoreNode(
                node_id=node_id,
                role=role,  # type: ignore[arg-type]
                state=JsonState(node_directory / "state.json", node_id),
                publisher=self.publish,
                logger=logger,
                replication_timeout=timeout,
                fault=fault,
                crash_handler=self.crash,
            )

    @staticmethod
    def crash() -> NoReturn:
        raise SimulatedCrash

    def publish(self, topic: str, message: Message) -> None:
        self.publications.append((topic, dict(message)))
        if topic.startswith("store/response/"):
            self.responses.append(dict(message))
            return

        target = topic.rsplit("/", maxsplit=1)[-1]
        if target not in self.available:
            return
        self.nodes[target].handle_message(topic, dict(message))

    @staticmethod
    def write_message(request_id: str, target: str, value: object = "value") -> Message:
        return {
            "request_id": request_id,
            "operation": "write",
            "key": "R",
            "value": value,
            "version": 0,
            "origin_sync_id": "sync-1",
            "target_store_id": target,
            "timestamp": "2026-07-26T00:00:00+00:00",
        }

    @staticmethod
    def read_message(request_id: str, target: str) -> Message:
        return {
            "request_id": request_id,
            "operation": "read",
            "key": "R",
            "value": None,
            "version": 0,
            "origin_sync_id": "sync-1",
            "target_store_id": target,
            "timestamp": "2026-07-26T00:00:00+00:00",
        }


class StoreProtocolTests(unittest.TestCase):
    def test_direct_write_replicates_and_w5_follows_two_w4(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cluster = InMemoryCluster(Path(temporary))
            message = cluster.write_message("req-direct", "store-1")

            cluster.publish(request_topic("store-1"), message)

            self.assertEqual(len(cluster.responses), 1)
            response = cluster.responses[0]
            self.assertEqual(response["status"], "success")
            self.assertEqual(response["acked_backups"], ["store-2", "store-3"])
            versions = {
                node.state.snapshot()["version"] for node in cluster.nodes.values()
            }
            self.assertEqual(versions, {1})
            w4_indexes = [
                index
                for index, (topic, _payload) in enumerate(cluster.publications)
                if topic == ack_topic("store-1")
            ]
            w5_index = next(
                index
                for index, (topic, _payload) in enumerate(cluster.publications)
                if topic == response_topic("sync-1")
            )
            self.assertEqual(len(w4_indexes), 2)
            self.assertTrue(all(index < w5_index for index in w4_indexes))

    def test_backup_forwards_w1_to_fixed_primary(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cluster = InMemoryCluster(Path(temporary))
            message = cluster.write_message("req-forward", "store-2")

            cluster.publish(request_topic("store-2"), message)

            forwarded = [
                payload
                for topic, payload in cluster.publications
                if topic == request_topic("store-1")
            ]
            self.assertEqual(len(forwarded), 1)
            self.assertEqual(forwarded[0]["forwarded_by"], "store-2")
            self.assertEqual(cluster.responses[0]["status"], "success")

    def test_each_node_serves_a_local_read_with_version(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cluster = InMemoryCluster(Path(temporary))
            cluster.publish(
                request_topic("store-1"),
                cluster.write_message("req-write", "store-1", {"counter": 1}),
            )
            cluster.responses.clear()

            for number, store_id in enumerate(cluster.nodes, start=1):
                cluster.publish(
                    request_topic(store_id),
                    cluster.read_message(f"read-{number}", store_id),
                )

            self.assertEqual(len(cluster.responses), 3)
            self.assertTrue(
                all(response["event"] == "R2" for response in cluster.responses)
            )
            self.assertEqual(
                {response["version"] for response in cluster.responses},
                {1},
            )

    def test_duplicate_request_does_not_increment_any_version(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cluster = InMemoryCluster(Path(temporary))
            message = cluster.write_message("same-request", "store-1")

            cluster.publish(request_topic("store-1"), message)
            cluster.publish(request_topic("store-1"), message)

            self.assertEqual(
                {node.state.snapshot()["version"] for node in cluster.nodes.values()},
                {1},
            )
            self.assertEqual(cluster.responses[-1]["status"], "success")

    def test_duplicate_survives_primary_state_reload(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            cluster = InMemoryCluster(directory)
            message = cluster.write_message("persisted-request", "store-1")
            cluster.publish(request_topic("store-1"), message)
            reloaded = JsonState(directory / "store-1" / "state.json", "store-1")

            result = reloaded.apply("persisted-request", "other-value", None)

            self.assertEqual(result.status, "duplicate")
            self.assertEqual(result.version, 1)

    def test_omitted_w4_times_out_without_false_success(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fault = FaultInjector(
                mode="omit_send",
                stage="before_w4",
                once=False,
            )
            cluster = InMemoryCluster(Path(temporary), store2_fault=fault)

            cluster.publish(
                request_topic("store-1"),
                cluster.write_message("req-no-w4", "store-1"),
            )

    def test_backup_crash_before_w4_times_out_without_false_success(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fault = FaultInjector(mode="crash", stage="before_w4")
            cluster = InMemoryCluster(Path(temporary), store2_fault=fault)

            cluster.publish(
                request_topic("store-1"),
                cluster.write_message("req-backup-crash", "store-1"),
            )

            self.assertEqual(cluster.responses[-1]["status"], "timeout")
            self.assertEqual(
                cluster.responses[-1]["missing_backups"],
                ["store-2"],
            )

            self.assertEqual(cluster.responses[-1]["status"], "timeout")
            self.assertEqual(cluster.responses[-1]["acked_backups"], ["store-3"])
            self.assertEqual(cluster.responses[-1]["missing_backups"], ["store-2"])
            self.assertFalse(
                any(
                    payload.get("status") == "success"
                    for topic, payload in cluster.publications
                    if topic == response_topic("sync-1")
                )
            )

    def test_omitted_receive_of_w3_times_out(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fault = FaultInjector(
                mode="omit_receive",
                stage="on_request",
                once=False,
            )
            cluster = InMemoryCluster(Path(temporary), store3_fault=fault)

            cluster.publish(
                request_topic("store-1"),
                cluster.write_message("req-no-w3", "store-1"),
            )

            self.assertEqual(cluster.responses[-1]["status"], "timeout")
            self.assertEqual(
                cluster.nodes["store-3"].state.snapshot()["version"],
                0,
            )

    def test_primary_crash_after_local_write_never_sends_w5(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fault = FaultInjector(
                mode="crash",
                stage="after_primary_write",
            )
            cluster = InMemoryCluster(Path(temporary), primary_fault=fault)

            with self.assertRaises(SimulatedCrash):
                cluster.publish(
                    request_topic("store-1"),
                    cluster.write_message("req-crash", "store-1"),
                )

            self.assertEqual(
                cluster.nodes["store-1"].state.snapshot()["version"],
                1,
            )
            self.assertEqual(cluster.responses, [])
            self.assertFalse(
                any(
                    topic.startswith("store/replication/")
                    for topic, _payload in cluster.publications
                )
            )

    def test_primary_crash_while_receiving_forwarded_w2(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fault = FaultInjector(mode="crash", stage="on_request")
            cluster = InMemoryCluster(Path(temporary), primary_fault=fault)

            cluster.publish(
                request_topic("store-2"),
                cluster.write_message("req-crash-w2", "store-2"),
            )

            self.assertEqual(cluster.responses, [])
            self.assertEqual(
                cluster.nodes["store-1"].state.snapshot()["version"],
                0,
            )

    def test_unavailable_primary_leaves_request_without_response(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cluster = InMemoryCluster(Path(temporary))
            cluster.available.remove("store-1")

            cluster.publish(
                request_topic("store-2"),
                cluster.write_message("req-primary-down", "store-2"),
            )

            self.assertEqual(cluster.responses, [])
            self.assertTrue(
                any(
                    topic == request_topic("store-1")
                    for topic, _payload in cluster.publications
                )
            )

    def test_idle_crash_is_injectable_without_a_request(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fault = FaultInjector(mode="crash", stage="idle")
            cluster = InMemoryCluster(Path(temporary), store3_fault=fault)

            with self.assertRaises(SimulatedCrash):
                cluster.nodes["store-3"].trigger_idle_fault()

    def test_replication_topics_are_distinct(self) -> None:
        self.assertNotEqual(
            replication_topic("store-2"),
            replication_topic("store-3"),
        )


if __name__ == "__main__":
    unittest.main()
