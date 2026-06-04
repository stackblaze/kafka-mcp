#!/usr/bin/env python3
"""
Kafka MCP Server — a Model Context Protocol server for Kafka, using FastMCP.

stackblaze fork: each tool resolves its KafkaManager per request (the target
bootstrap + access mode arrive as HTTP headers from the kubero chat broker —
see kafka_connection.get_manager). Write tools refuse under restricted mode.
"""

import json
import logging
from typing import Any, Dict, Optional

from mcp.server.fastmcp import FastMCP

from kafka_connection import get_manager
from kafka_utils import (
    KAFKA_BEST_PRACTICES,
    KAFKA_PERFORMANCE_TUNING,
    KAFKA_TROUBLESHOOTING_GUIDE,
    RestrictedError,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("kafka-mcp-server")

mcp = FastMCP("Kafka MCP Server")


def _err(e: Exception) -> str:
    if isinstance(e, RestrictedError):
        return f"Refused: {e}"
    return f"Error: {e}"


# ---------- Read tools (available in restricted mode) ----------

@mcp.tool()
def kafka_cluster_info() -> str:
    """Cluster id + broker list for the selected Kafka add-on."""
    try:
        return json.dumps(get_manager().cluster_info(), indent=2)
    except Exception as e:
        return _err(e)


@mcp.tool()
def kafka_list_topics() -> str:
    """List all topics in the Kafka cluster."""
    try:
        topics = get_manager().list_topics()
        if not topics:
            return "No topics found in the Kafka cluster."
        return "Topics in Kafka cluster:\n" + "\n".join(
            f"• {t['name']} (partitions: {t['partitions']}, replication: {t['replication_factor']})"
            for t in topics
        )
    except Exception as e:
        return _err(e)


@mcp.tool()
def kafka_get_topic_info(name: str) -> str:
    """Get detailed information about a specific topic (partitions, leaders, ISR)."""
    try:
        return json.dumps(get_manager().get_topic_info(name), indent=2)
    except Exception as e:
        return _err(e)


@mcp.tool()
def kafka_list_consumer_groups() -> str:
    """List all consumer groups in the cluster."""
    try:
        groups = get_manager().list_consumer_groups()
        if not groups:
            return "No consumer groups found."
        return json.dumps(groups, indent=2)
    except Exception as e:
        return _err(e)


@mcp.tool()
def kafka_describe_consumer_group(group_id: str) -> str:
    """Per-partition committed offset + lag for a consumer group."""
    try:
        return json.dumps(get_manager().describe_consumer_group(group_id), indent=2)
    except Exception as e:
        return _err(e)


@mcp.tool()
def kafka_consume_messages(
    topic: str, max_messages: int = 20, from_beginning: bool = True
) -> str:
    """Peek up to `max_messages` from a topic (read-only; 5s timeout)."""
    try:
        return json.dumps(
            get_manager().consume_messages(topic, max_messages, from_beginning),
            indent=2,
        )
    except Exception as e:
        return _err(e)


# ---------- Write tools (refused under restricted mode) ----------

@mcp.tool()
def kafka_create_topic(
    name: str,
    partitions: int = 1,
    replication_factor: int = 1,
    config: Optional[Dict[str, str]] = None,
) -> str:
    """Create a new Kafka topic. (Refused on read-only add-ons.)"""
    try:
        return json.dumps(
            get_manager().create_topic(name, partitions, replication_factor, config),
            indent=2,
        )
    except Exception as e:
        return _err(e)


@mcp.tool()
def kafka_delete_topic(name: str) -> str:
    """Delete a Kafka topic. (Refused on read-only add-ons.)"""
    try:
        return json.dumps(get_manager().delete_topic(name), indent=2)
    except Exception as e:
        return _err(e)


@mcp.tool()
def kafka_send_message(
    topic: str, message: Optional[Any] = None, key: Optional[str] = None
) -> str:
    """Produce a message to a Kafka topic. (Refused on read-only add-ons.)"""
    if message is None:
        return "Error: 'message' must be provided."
    try:
        return json.dumps(get_manager().send_message(topic, message, key), indent=2)
    except Exception as e:
        return _err(e)


# ---------- Prompts ----------

@mcp.prompt()
def kafka_troubleshoot(issue: str) -> str:
    """Get troubleshooting guidance for a Kafka issue."""
    return KAFKA_TROUBLESHOOTING_GUIDE.format(issue=issue)


@mcp.prompt()
def kafka_best_practices() -> str:
    """Provide Kafka best-practices guidance."""
    return KAFKA_BEST_PRACTICES


@mcp.prompt()
def kafka_performance_tuning() -> str:
    """Provide Kafka performance-tuning recommendations."""
    return KAFKA_PERFORMANCE_TUNING


if __name__ == "__main__":
    mcp.run()
