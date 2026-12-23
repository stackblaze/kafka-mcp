#!/usr/bin/env python3
"""
Kafka Utilities - Core Kafka operations and management functionality.

stackblaze fork: a KafkaManager can be built from a bootstrap string directly
(KafkaManager.from_bootstrap) and carries an `restricted` flag. In restricted
(read-only) mode every mutating operation refuses BEFORE touching Kafka — the
fail-safe surface the kubero chat broker grants on production add-ons.
"""

import json
import logging
import ssl
from pathlib import Path
from typing import Any, Dict, List, Optional

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import (
    IncompatibleBrokerVersion,
    InvalidPartitionsError,
    InvalidReplicationFactorError,
    KafkaError,
    NoBrokersAvailable,
    TopicAlreadyExistsError,
    UnknownTopicOrPartitionError,
)

# Configure logging
logger = logging.getLogger("kafka-utils")


class RestrictedError(PermissionError):
    """Raised when a write op is attempted on a read-only (restricted) add-on."""


def scram_over_tls(username: str, password: str, ca_pem: str) -> Dict[str, Any]:
    """Client settings: SCRAM-SHA-512 over TLS, trusting only the given CA."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)  # checks chain + host name
    context.load_verify_locations(cadata=ca_pem)
    return {
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "SCRAM-SHA-512",
        "sasl_plain_username": username,
        "sasl_plain_password": password,
        "ssl_context": context,
    }


class KafkaManager:
    """Manages Kafka connections and operations."""

    def __init__(
        self,
        config_file: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
        restricted: bool = False,
    ):
        self.config_file = Path(config_file) if config_file else None
        self.config = config if config is not None else self._load_config()
        self.restricted = restricted
        self.admin_client = None
        self.producer = None

    @classmethod
    def from_bootstrap(
        cls,
        bootstrap: str,
        restricted: bool = False,
        security: Optional[Dict[str, Any]] = None,
    ) -> "KafkaManager":
        """Build a manager from a bootstrap-servers string (connection-from-request)."""
        return cls(
            config={
                "bootstrap.servers": bootstrap,
                "client.id": "kubero-kafka-mcp",
                **(security or {}),
            },
            restricted=restricted,
        )

    def _require_unrestricted(self) -> None:
        if self.restricted:
            raise RestrictedError(
                "This add-on is attached read-only (restricted mode); "
                "writes (produce / create / delete) are not allowed."
            )

    def _load_config(self) -> Dict[str, Any]:
        """Load Kafka configuration from a properties file."""
        config = {}
        try:
            with open(self.config_file, "r") as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#"):
                        if "=" in line:
                            key, value = line.split("=", 1)
                            config[key.strip()] = value.strip()
            logger.info(f"Loaded Kafka config from {self.config_file}")
            return config
        except Exception as e:
            logger.error(f"Failed to load config file {self.config_file}: {e}")
            raise

    def _client_kwargs(self) -> Dict[str, Any]:
        return {
            k: v
            for k, v in self.config.items()
            if k not in ["bootstrap.servers", "client.id"]
        }

    def _bootstrap(self) -> str:
        return self.config.get("bootstrap.servers", "localhost:9092")

    def _get_admin_client(self) -> KafkaAdminClient:
        # Always use a FRESH admin client. kafka-python's admin connection goes
        # stale once the broker idle-closes it, and reusing it *hangs* rather
        # than reconnecting. Admin ops are infrequent + interactive, so the ~1s
        # reconnect is fine; request_timeout_ms guarantees we never hang past
        # the chat broker's call timeout.
        if self.admin_client is not None:
            try:
                self.admin_client.close()
            except Exception:
                pass
            self.admin_client = None
        try:
            self.admin_client = KafkaAdminClient(
                bootstrap_servers=self._bootstrap(),
                client_id=self.config.get("client.id", "kubero-kafka-mcp"),
                request_timeout_ms=20000,
                api_version_auto_timeout_ms=15000,
                **self._client_kwargs(),
            )
        except ssl.SSLCertVerificationError as e:
            raise ConnectionError("Kafka's certificate is not trusted") from e
        except NoBrokersAvailable as e:
            raise ConnectionError("Kafka cannot be reached") from e
        except IncompatibleBrokerVersion as e:
            # What kafka-python makes of a refused login while it still
            # finds out the broker's version.
            if "sasl_mechanism" not in self.config:
                raise
            raise ConnectionError(
                "Kafka refused the username or password"
            ) from e
        return self.admin_client

    def _get_producer(self) -> KafkaProducer:
        if self.producer is None:
            self.producer = KafkaProducer(
                bootstrap_servers=self._bootstrap(),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                request_timeout_ms=20000,
                api_version_auto_timeout_ms=15000,
                max_block_ms=20000,
                **self._client_kwargs(),
            )
        return self.producer

    # ---------- Reads (allowed in restricted mode) ----------

    def cluster_info(self) -> Dict[str, Any]:
        """Broker list + cluster id."""
        try:
            admin = self._get_admin_client()
            cluster = admin._client.cluster
            brokers = [
                {"node_id": b.nodeId, "host": b.host, "port": b.port}
                for b in cluster.brokers()
            ]
            return {
                "status": "success",
                "bootstrap": self._bootstrap(),
                "cluster_id": getattr(cluster, "_cluster_id", None),
                "broker_count": len(brokers),
                "brokers": brokers,
            }
        except Exception as e:
            return {"status": "error", "message": f"Failed to get cluster info: {e}"}

    def list_topics(self) -> List[Dict[str, Any]]:
        try:
            admin = self._get_admin_client()
            metadata = admin.describe_topics()
            if metadata is None:
                return []
            topics = []
            for topic_metadata in metadata:
                topics.append(
                    {
                        "name": topic_metadata.get("topic"),
                        "partitions": len(topic_metadata.get("partitions")),
                        "replication_factor": (
                            len(topic_metadata.get("partitions")[0].get("replicas"))
                            if topic_metadata.get("partitions")
                            else 0
                        ),
                    }
                )
            return sorted(topics, key=lambda x: x["name"])
        except Exception as e:
            logger.error(f"Failed to list topics: {e}")
            raise

    def get_topic_info(self, name: str) -> Dict[str, Any]:
        try:
            admin = self._get_admin_client()
            metadata = admin.describe_topics([name])
            if not metadata:
                return {"status": "error", "message": f"Topic '{name}' not found"}
            topic_metadata = metadata[0]
            partitions_info = []
            for partition in topic_metadata.get("partitions"):
                partitions_info.append(
                    {
                        "partition_id": partition.get("partition"),
                        "leader": partition.get("leader"),
                        "replicas": partition.get("replicas"),
                        "isr": partition.get("isr"),
                    }
                )
            return {
                "status": "success",
                "topic": {
                    "name": name,
                    "partitions": partitions_info,
                    "partition_count": len(partitions_info),
                    "replication_factor": (
                        len(partitions_info[0]["replicas"]) if partitions_info else 0
                    ),
                },
            }
        except Exception as e:
            logger.error(f"Failed to get topic info for {name}: {e}")
            return {
                "status": "error",
                "message": f"Failed to get topic info for '{name}': {e}",
            }

    def list_consumer_groups(self) -> List[Dict[str, Any]]:
        try:
            admin = self._get_admin_client()
            groups = admin.list_consumer_groups()
            return [
                {"group_id": g[0], "protocol_type": g[1] if len(g) > 1 else ""}
                for g in groups
            ]
        except Exception as e:
            logger.error(f"Failed to list consumer groups: {e}")
            raise

    def describe_consumer_group(self, group_id: str) -> Dict[str, Any]:
        """Per-partition committed offset + lag for a consumer group."""
        consumer = None
        try:
            admin = self._get_admin_client()
            offsets = admin.list_consumer_group_offsets(group_id)
            consumer = KafkaConsumer(
                bootstrap_servers=self._bootstrap(),
                enable_auto_commit=False,
                **self._client_kwargs(),
            )
            members = []
            end_offsets = consumer.end_offsets(list(offsets.keys())) if offsets else {}
            for tp, meta in offsets.items():
                end = end_offsets.get(tp, 0)
                cur = meta.offset
                members.append(
                    {
                        "topic": tp.topic,
                        "partition": tp.partition,
                        "current_offset": cur,
                        "log_end_offset": end,
                        "lag": max(end - cur, 0) if cur >= 0 else end,
                    }
                )
            return {"status": "success", "group_id": group_id, "members": members}
        except Exception as e:
            logger.error(f"Failed to describe group {group_id}: {e}")
            return {"status": "error", "message": f"Failed to describe group: {e}"}
        finally:
            if consumer is not None:
                consumer.close()

    def consume_messages(
        self, topic: str, max_messages: int = 20, from_beginning: bool = True
    ) -> Dict[str, Any]:
        """Peek up to `max_messages` from a topic (read-only)."""
        consumer = None
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=self._bootstrap(),
                auto_offset_reset="earliest" if from_beginning else "latest",
                enable_auto_commit=False,
                consumer_timeout_ms=5000,
                **self._client_kwargs(),
            )
            messages = []
            for msg in consumer:
                try:
                    value = msg.value.decode("utf-8") if msg.value is not None else None
                except Exception:
                    value = repr(msg.value)
                try:
                    key = msg.key.decode("utf-8") if msg.key is not None else None
                except Exception:
                    key = repr(msg.key)
                messages.append(
                    {
                        "partition": msg.partition,
                        "offset": msg.offset,
                        "timestamp": msg.timestamp,
                        "key": key,
                        "value": value,
                    }
                )
                if len(messages) >= min(max_messages, 200):
                    break
            return {"status": "success", "topic": topic, "messages": messages}
        except Exception as e:
            logger.error(f"Failed to consume from {topic}: {e}")
            return {"status": "error", "message": f"Failed to consume: {e}"}
        finally:
            if consumer is not None:
                consumer.close()

    # ---------- Writes (refused in restricted mode) ----------

    def create_topic(
        self,
        name: str,
        num_partitions: int = 1,
        replication_factor: int = 1,
        config: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        self._require_unrestricted()
        if num_partitions < 1:
            return {"status": "error", "message": "Number of partitions must be at least 1."}
        if replication_factor < 1 and replication_factor != -1:
            return {"status": "error", "message": "Replication factor must be at least 1 or -1 for default."}
        try:
            admin = self._get_admin_client()
            topic = NewTopic(
                name=name,
                num_partitions=num_partitions,
                replication_factor=replication_factor,
                topic_configs=config or {},
            )
            admin.create_topics([topic])
            return {
                "status": "success",
                "message": f"Topic '{name}' created successfully",
                "topic": {
                    "name": name,
                    "partitions": num_partitions,
                    "replication_factor": replication_factor,
                },
            }
        except TopicAlreadyExistsError:
            return {"status": "error", "message": f"Topic '{name}' already exists"}
        except InvalidReplicationFactorError:
            return {"status": "error", "message": "Invalid replication factor."}
        except InvalidPartitionsError:
            return {"status": "error", "message": "Invalid number of partitions."}
        except KafkaError as e:
            logger.error(f"Kafka error while creating topic '{name}': {e}")
            return {"status": "error", "message": f"Kafka error: {e}"}
        except Exception as e:
            logger.exception(f"Unexpected error while creating topic {name}")
            return {"status": "error", "message": f"Unexpected error: {e}"}

    def delete_topic(self, name: str) -> Dict[str, Any]:
        self._require_unrestricted()
        try:
            admin = self._get_admin_client()
            admin.delete_topics([name])
            return {"status": "success", "message": f"Topic '{name}' deleted successfully"}
        except UnknownTopicOrPartitionError:
            return {"status": "error", "message": f"Topic '{name}' does not exist."}
        except KafkaError as e:
            logger.error(f"Kafka error while deleting topic '{name}': {e}")
            return {"status": "error", "message": f"Kafka error: {e}"}
        except Exception as e:
            logger.error(f"Failed to delete topic '{name}': {e}")
            return {"status": "error", "message": f"Failed to delete topic: {e}"}

    def send_message(
        self, topic: str, message: Optional[Any], key: Optional[str] = None
    ) -> Dict[str, Any]:
        self._require_unrestricted()
        try:
            producer = self._get_producer()
            future = producer.send(
                topic, value=message, key=key.encode("utf-8") if key else None
            )
            record_metadata = future.get(timeout=10)
            return {
                "status": "success",
                "message": f"Message sent to topic '{topic}'",
                "metadata": {
                    "topic": record_metadata.topic,
                    "partition": record_metadata.partition,
                    "offset": record_metadata.offset,
                },
            }
        except RestrictedError:
            raise
        except Exception as e:
            logger.error(f"Failed to send message to topic '{topic}': {e}")
            return {"status": "error", "message": f"Failed to send message: {e}"}

    def close(self):
        if self.admin_client:
            self.admin_client.close()
        if self.producer:
            self.producer.close()


# Troubleshooting / best-practices content (trimmed from upstream).
KAFKA_TROUBLESHOOTING_GUIDE = """
# Kafka Troubleshooting Guide

## Issue: {issue}

Check broker connectivity (verify bootstrap.servers reachable), validate
configuration (security/SASL/SSL, topic configs), and monitor key metrics
(broker CPU/memory, disk I/O, network latency, partition distribution). For
performance tune producer batch.size/linger.ms and consumer
fetch.min.bytes/max.poll.records; for consumer lag scale consumers and optimize
processing; for durability verify acks=all + min.insync.replicas.
"""

KAFKA_BEST_PRACTICES = """
Kafka best practices: topic design (naming, partition strategy, replication
factor), performance (producer/consumer config, batching), security (authn,
authz, encryption in transit/at rest), monitoring (key metrics, alerting), and
operational excellence (deployment strategy, backup/recovery, capacity planning).
"""

KAFKA_PERFORMANCE_TUNING = """
Kafka performance tuning: producer batch.size/linger.ms/compression for
throughput, acks=all + enable.idempotence for reliability; consumer
fetch.min.bytes/max.poll.records; broker num.network.threads/num.io.threads,
log.segment.bytes and retention; topic partition count ~= target throughput /
partition throughput, replication.factor>=3 with min.insync.replicas=2 in prod.
"""
