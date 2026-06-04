#!/usr/bin/env python3
"""
stackblaze fork CLI entrypoint.

Adds transport selection + connection-from-request to the upstream stdio server
so ONE long-lived Deployment can serve every Kafka add-on: the kubero chat
broker passes the target bootstrap + access mode per request as HTTP headers
(X-Kubero-DB-URI = kafka://host:9092, X-Kubero-Access-Mode).
"""

import os

import click


@click.command()
@click.option(
    "--transport",
    type=click.Choice(["stdio", "sse", "streamable-http"]),
    default="stdio",
    help="MCP transport (default stdio).",
)
@click.option(
    "--connection-from-request",
    is_flag=True,
    help=(
        "Per-request connection mode: read the target bootstrap from the "
        "X-Kubero-DB-URI header (kafka://host:port) + access mode from "
        "X-Kubero-Access-Mode, instead of binding one cluster at boot. "
        "Requires an HTTP transport."
    ),
)
@click.option("--streamable-http-host", default="127.0.0.1", help="HTTP bind host")
@click.option("--streamable-http-port", default=8000, type=int, help="HTTP bind port")
def cli(transport, connection_from_request, streamable_http_host, streamable_http_port):
    if connection_from_request:
        os.environ["KAFKA_CONNECTION_FROM_REQUEST"] = "1"

    # Import AFTER the env is set so the connection layer sees the flag.
    from server import mcp

    if transport in ("streamable-http", "sse"):
        mcp.settings.host = streamable_http_host
        mcp.settings.port = streamable_http_port

    mcp.run(transport=transport)


if __name__ == "__main__":
    cli()
