# stackblaze fork notes

`stackblaze/kafka-mcp` is a fork of [`Joel-hanson/kafka-mcp-server`](https://github.com/Joel-hanson/kafka-mcp-server)
(kept as the `upstream` remote) — the **per-add-on Kafka admin MCP** the kubero
chat attaches when a Kafka add-on is selected in the context selector. Same
broker model as [`postgres-dba-mcp`] / [`redis-dba-mcp`] / [`mysql-dba-mcp`].

## What the fork adds

1. **Connection-from-request** (`kafka_connection.py`): one long-lived
   Deployment serves every Kafka add-on. The target bootstrap servers + access
   mode arrive per request as HTTP headers set by the kubero broker —
   `X-Kubero-DB-URI` = `kafka://<bootstrap>` and `X-Kubero-Access-Mode` =
   `restricted|unrestricted` — read via the lowlevel `request_ctx` contextvar so
   tools need no `Context` plumbing. Per-`(bootstrap, restricted)` `KafkaManager`
   cache. Missing header / invalid mode ⇒ **restricted** (fail safe).
   A Kafka with a password also gets `X-Kubero-Kafka-Username`,
   `X-Kubero-Kafka-Password` and `X-Kubero-Kafka-CA` (base64 of the PEM):
   SCRAM-SHA-512 over TLS, certificate and host name checked. Without them the
   connection is plaintext as before.

2. **Restricted (read-only) mode** (`kafka_utils.py`): `create_topic`,
   `delete_topic`, `send_message` refuse via `_require_unrestricted()` BEFORE
   touching Kafka. Reads (`list_topics`, `get_topic_info`, `list_consumer_groups`,
   `describe_consumer_group`, `consume_messages`, `cluster_info`) always allowed.
   Production add-ons are attached restricted by the broker.

3. **HTTP transport + CLI** (`main.py`): a click entrypoint adds
   `--transport streamable-http --connection-from-request --streamable-http-host
   --streamable-http-port` (upstream was stdio-only). The k8s Deployment runs it
   on `:3010`.

## Deploy

ClusterIP `kafka-mcp:3010` in ns `kubero-mcp` on each workload cluster (see
`deploy/`). No public ingress. The kubero server's feature-MCP broker reaches it
via apiserver port-forward and registers `Kafka → {prefix:'kafka', svc:'kafka-mcp',
port:3010, path:'/mcp'}`; the bootstrap is resolved by
`KafkaBrowserService.resolveAddonConnectionForBroker` (`<instance>-kafka-bootstrap.<ns>.svc:9092`).

CI mirrors the other stackblaze MCP forks (auto-tag on main → docker-release to
GHCR; PR build-only). Tag line `vX.Y.Z-sb.NN`.
