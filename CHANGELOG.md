# Changelog

All notable changes are recorded here. Format: [Keep a Changelog](https://keepachangelog.com/), versions follow SemVer.

## [Unreleased]

### Added
- A `Publish crates` workflow that waits when crates.io limits new crates and can be run again, and a README for
  every crate.

### Fixed
- The release workflow builds the APT and YUM repositories: the scripts it calls were not executable, and signing
  the `.rpm` files failed with rpm 6.
- `examples/gen-certs.sh`, `packaging/build.sh` and `bench/run.sh` are executable, so the documented commands work.

## [v0.1.0]

### Fixed
- Install links for the APT and YUM repositories point at `kovaiedge.io/indiMQ`, the project's address. The path
  is case-sensitive, and the old one returned 404.
- The `.deb` packages name a real maintainer address.
- The release workflow passes the right arguments to `cargo cyclonedx` and `cargo about`.
- `cargo doc --workspace` no longer writes the CLI binary and the broker library to the same `target/doc/indimq`.
- The client's `quic://` transport tries every address a host name resolves to, so `quic://localhost` no longer
  times out where localhost resolves to `::1` first and the broker listens on IPv4.
- Dashboard login and the user and password endpoints reject a request with no username or password
  (400) instead of treating it as an empty password.

### Changed
- Storage moved to redb 5 and the minimum Rust version is now 1.90. Database files written by earlier
  builds (the `[persistence]` store, `metrics.redb` and the client offline store) can't be read: they are
  renamed to `<name>.v2.bak` and a new file is started. With `fsync = false`, commits are now made durable
  at least once a second, so a crash (not only a power loss) can lose up to a second of changes.
- TCP keepalive is now on for client connections by default (60 s idle, 15 s interval, 4 probes); set
  `[listeners.tcp] keepalive = false` for the old behaviour.

### Added
- `indimq`, a command-line MQTT client (`indimq-cli` crate): `pub`, `sub` and `req` with the options of
  mosquitto_pub, mosquitto_sub and mosquitto_rr where they exist; every transport, MQTT 5 properties, `-F` and
  `--json` output, `--retained-only`, `--remove-retained`, exit code 27 on `-W` timeout. It is in the `.deb`,
  `.rpm`, tarballs and container image.
- TCP socket options per listener (`[listeners.tcp]`): `nodelay`, TCP keepalive (on by default: 60 s idle,
  15 s interval, 4 probes), `send_buffer`, `recv_buffer`, `backlog`, `reuse_port`, `linger_secs` and
  `user_timeout_ms` (Linux). Library: `ListenerConfig::with_tcp(TcpOptions)`.
- Community and sponsorship: `SUPPORT.md`, `CODE_OF_CONDUCT.md`, issue forms that route questions to
  Discussions and Discord, a Sponsor button (`.github/FUNDING.yml`), a vulnerability reporting address in
  `SECURITY.md`, and Community and Sponsor sections on the website.
- Contributor guide with branch and commit conventions, `RELEASING.md`, a PR template and a `PR checks`
  workflow (conventional title, DCO sign-off, CHANGELOG entry).
- Cargo features for every component of `indimqd`: `tls`, `ws`, `persist`, `quic`, `pq`, `api`, `dashboard`,
  `rules`, `sparkplug`, `mcp`, `mqttsn` (all on by default). A config section for a feature that is not
  built in fails at start and with `--check`, naming the feature. `indimqd -V` lists the compiled features.
  The library crates (`indimq-config`, `indimq-dashboard`, `indimq-rules`, `indimq-mcp`) gained matching features.
- Environment-variable overrides: `INDIMQ__<SECTION>__<KEY>=<value>`, list elements by name or index,
  `__FILE` for secrets, and `INDIMQ_CONFIG` for the config path. Overridden key names are logged, values never.
- `[api]`: the REST API alone on its own port, without the web console. Bearer tokens or HTTP Basic
  (`name:token`), roles as in the dashboard, Swagger UI with the `dashboard` feature only.
- API tokens can be stored hashed: `token_sha256` in `[[api.tokens]]` and `[[dashboard.api_tokens]]`.
  `indimqd --new-token` and `indimqd --token-hash <token>`.
- `indimq-client`, a Rust MQTT 3.1.1/5 client library (works with any broker):
  - transports: `mqtt`, `mqtts`, `ws`, `wss`, `quic` and `unix` URLs;
  - auto-reconnect with backoff and jitter, re-subscribing when the session is lost, and resending
    unacknowledged QoS 1/2 messages with DUP;
  - an offline queue, optionally kept on disk across restarts (`persist`);
  - MQTT 5 request/response;
  - optional post-quantum TLS (`pq`);
  - a Sparkplug B `EdgeNode` (bdSeq, seq, NDEATH will, rebirth on reconnect and on NCMD);
  - an MQTT-SN client over UDP (registration, predefined and short topics, QoS -1..2, sleep/wake,
    keep-alive with reconnect);
  - a size limit per subscription: drop oldest, drop newest, or backpressure (`Limit`), with a
    dropped-message count.

  See `docs/client.md`. The Sparkplug B and MQTT-SN codecs moved into `indimq-codec` (features `sparkplug`
  and `mqttsn`), so the client does not depend on the broker. The old module paths re-export them.
- Client libraries for C (`indimq-c`, C11 with a portable platform layer) and C++ (`indimq-cpp`, C++17), in their
  own repositories, next to the Python client (`indimq-python`).
- A `min-size` build profile and a `tiny_broker` example. The measured footprint is in
  `docs/footprint.md`: 0.83 MB core broker, 2.7 MB idle, about 7 KB per client.
- Optional post-quantum TLS key exchange: `[tls] key_exchange = "hybrid"` (X25519MLKEM768 preferred, classic
  fallback) or `"pq_only"` (ML-KEM only, TLS 1.3 only), for TLS/WSS/QUIC listeners, cluster links, the dashboard
  and MCP; outgoing webhooks use hybrid at most. Library: `indimq::tls::set_key_exchange`, `pq` feature
  (aws-lc-rs backend, default in `indimqd`). The dashboard shows the mode. See `docs/post-quantum.md`.
- Benchmarks re-run with the test machine documented: `docs/benchmarks.md`, raw results in `bench/`, and
  `bench/run.sh` to repeat them. The website has a Benchmarks section with the environment and results.
- Dashboard: enlarge any overview chart (and switch it to full screen); the Retained page can include the broker's
  `$SYS` status topics.

### Changed
- The name is written IndiMQ everywhere: logo, dashboard, README, docs, log messages and the MCP server name.
- Website: new headline and description, and a new hero animation of messages being published into IndiMQ
  and delivered to each subscriber.
- Dashboard: neutral sidebar without its own scrollbar, chart tooltips only on the chart under the pointer, plain-
  language page descriptions without configuration-file key names, aligned controls in the users table, no inner
  scroller on the MQTT settings tabs.
- The overview's retained count leaves out the broker's own `$SYS` topics, so it matches the Retained page
  (`retained_sys` in `GET /api/overview` has the rest).
- Website: the project is written IndiMQ and the repository is `kovaiedge/IndiMQ`; new hero showing live traffic,
  new use-case illustrations.
- Configuration reference rebuilt as a docs site in the style of the EMQX and NanoMQ references: an overview page
  (files, which value wins, checking, a minimal file) and one page per section with the annotated example from
  `indimq.example.toml`, every key with type, default, allowed range and a "live in dashboard" mark, a grouped
  menu, "On this page", copyable key links, previous/next links and search across all pages (`/` or Ctrl+K).
- Redesigned website following the section order of enterprise MQTT product pages: announcement bar, dropdown
  menus with a phone menu, hero with a quick-install command and a device-to-cloud flow, key numbers, numbered
  capabilities with matching visuals, benefit cards, dashboard preview, deployment options, filterable use cases,
  FAQ and a fuller footer. The configuration reference and REST API pages share the same header, menus, footer
  and styles, kept once in `website/partials/` and copied in by `website/build-site.py`.
- Dashboard layout modelled on EMQX's: menu grouped into Monitoring, Access control, Integration, Management,
  Diagnose and System (collapsible groups, collapsible rail, slide-out menu on phones), breadcrumbs, a user menu,
  live overview cards with one-hour sparklines, a health list and a node topology view, client detail pages
  (`#clients/<id>`) with tabs, a Flows page that draws topics → rules → actions, and tabbed MQTT settings.
- MQTT settings editable at runtime (`MqttSettings`, `GET/PUT /api/settings`, dashboard page): applied to new
  connections without a restart and saved in the runtime file, which overrides `[broker]`/`[protection]`.
  Flapping detection, failed-login bans and slow-subscriber protection each have an `enabled` switch.
- New `[broker]` keys: `max_client_id_len`, `max_qos`, `retain_available`, `wildcard_subscription`,
  `shared_subscription`, `idle_timeout_secs`, `keep_alive_multiplier`, `queue_qos0`, `max_queued_bytes`,
  `max_retained_payload`, `log_file`, `log_rotation`, `log_max_files`. MQTT 5 clients see the limits in CONNACK.
- Logging control: runtime log filter, an in-memory buffer of recent lines, rotated log files
  (`GET /api/logs`, `GET /api/logs/download`, `PUT /api/logs/settings`).
- Dashboard logins managed in the UI and API (`/api/dashboard/users`, `PUT /api/me/password`).
- Backup and restore (`GET /api/backup`, `POST /api/restore` with `dry_run` and `sections`).
- `indimqd --print-schema settings` and `schemas/indimq-settings.schema.json`.
- Dropped messages by reason (EMQX-style): `no_subscribers`, `queue_full`, `offline`, `expired`, `too_large`,
  `not_authorized`, `plugin`, `cluster_buffer`, `retained_full` (`indimq::DropReason`, `StatsSnapshot::drops`,
  `$SYS/broker/messages/dropped/<reason>`, MCP `get_stats`). `no_subscribers` is counted but is not part of `dropped`.
  Dashboard: a Drops page (reasons over time, what each means and what to do, clients and peers that drop) and
  `GET /api/drops`.
- Rule engine pages in the dashboard: rules (create, edit, enable/disable, reset counters, delete, dry-run SQL on a
  sample message) and connectors (MQTT bridge, webhook, file, log; secrets masked). Changes apply at once and are
  saved to `runtime.json`. `RuleEngine` is now a cheap-clone handle with runtime APIs (`upsert_rule`,
  `set_rule_enabled`, `upsert_connector`, `test`, ...) and `RuleEngine::with_connectors`.
- Listeners can be disabled and enabled (`enabled = false`, dashboard switch, `POST /api/listeners/{name}/disable`).
- REST API docs: OpenAPI 3.1 at `/api/openapi.json` and Swagger UI at `/api/docs` (vendored, works offline;
  `swagger-ui` feature). Generated by `scripts/gen-openapi.py`; a test checks it matches the routes.
- Light / dark / system theme switch in the dashboard, the website and the configuration reference.
- Dashboard UX: live indicator with pause, clickable KPI tiles, stacked success/error toasts, `/` focuses search.
- Configuration reference generated from the code: `indimqd --print-schema` (JSON Schema from the config structs and
  their doc comments), `schemas/indimq.schema.json`, `docs/configuration.md` and `website/configuration.html`;
  editor completion through Taplo (`.taplo.toml`, `#:schema`); CI checks they are current and validates every
  example config. The reference ships in the packages under `/usr/share/doc/indimq/`.
- Logo and favicon (`assets/brand/`), used on the website, the dashboard and the README.
- Web dashboard (`indimq-dashboard`, `[dashboard]`): overview with live rates, clients, subscriptions, retained
  messages, message tester, bans, ACL rules, listeners, cluster, Sparkplug; admin/viewer roles, HTTPS, API tokens,
  CSRF protection, login throttling; demo mode (`#demo`).
- Dashboard: interactive overview charts (1h / 1d / 3d / 7d / 15d / 30d, shared crosshair, legend toggles,
  drag-to-zoom, CSV) backed by 30 days of tiered history in `metrics.redb` (`metrics_path`, `metrics_days`);
  `GET /api/metrics?range=`.
- Dashboard: Authentication page and `/api/auth/users` (add, change password, superuser, delete).
- Dashboard: add, edit and delete listeners and cluster peers at runtime; cluster settings saved for the next
  start; changes stored in `runtime.json` (`[broker] runtime_file`), which overrides the config file.
- Dashboard: EMQX-style client metrics (messages and bytes in/out, drops, keepalive, inflight, queue, awaiting
  PUBREL, connect/disconnect times) and `GET /api/clients/{id}` with subscription options.
- `indimq-config`: listener and cluster specs, the runtime file and live edits, shared by `indimqd` and the dashboard.
- `BrokerHandle::add_listener`, `remove_listener`, `add_cluster_peer`, `remove_cluster_peer`, `client`;
  `ClientSummary` gains per-session metrics; `AuthStore::set_superuser`.
- TLS for HTTP: `indimq-http` shared server/client; MCP over HTTPS with optional client certificates
  (`mcp.cert`, `mcp.key`, `mcp.client_ca`); webhooks to `https://` with `ca_file` and client certificates;
  `INDIMQ_MCP_CA` for the stdio bridge.
- `indimqd --password-hash` (PBKDF2 / SCRAM-SHA-256 credentials for `[auth]` and `[dashboard]` users).
- `examples/`: 16 scenarios plus Rust embedding examples, all configs validated in CI.
- `website/`: project site, deployed to GitHub Pages by the release workflow with the dashboard demo.
- `BrokerHandle::listeners`, `retained`, `delete_retained`, `node_name`, `persistence_enabled`;
  `ClientSummary` gains `peer` and `session_expiry`.
- Persistence (`[persistence]`, redb): retained messages, persistent sessions with subscriptions, offline queues and
  the unacknowledged in-flight window, and delayed messages survive restarts and crashes. Group commit, optional fsync.
- Protection: bans by client id / username / IP (API, MCP tools `ban`, `unban`, `list_bans`), automatic bans for
  flapping clients and repeated authentication failures, slow-subscriber detection (warn / disconnect / ban) and a
  socket write timeout.
- MQTT 5 server redirection (Server Reference at CONNECT and when draining), Response Information.
- Delayed publish (`$delayed/<secs>/<topic>`), topic rewrite rules, auto-subscribe on connect.
- Listeners: PROXY protocol v1/v2, Unix domain sockets, MQTT over QUIC (quinn).
- `indimq-mqttsn`: MQTT-SN v1.2 gateway (QoS -1..2, REGISTER both ways, predefined/short topics, wills, sleeping
  clients, SEARCHGW/ADVERTISE, retransmission).
- `$SYS/broker/messages/delayed` and `$SYS/broker/protection/*`.

### Changed
- `indimqd` always loads the rule engine (idle cost: one atomic load per publish), so rules can be added at runtime.
- `RuleEngine::test` and the rule/connector config types derive `Serialize`; connector configs are editable.
- `DisconnectReason` is `#[non_exhaustive]` and gains `SlowConsumer`, `Banned`, `Redirected`.
- `ListenerConfig` has a `proxy_protocol` field (use the constructors or `..` to stay source-compatible).
- Dashboard `sample_secs` defaults to 10; `history` is ignored (see `metrics_days`); `GET /api/metrics` returns
  `points` instead of `samples`.

- Packaging: `.deb` and `.rpm` (systemd unit, `indimq` user, hardened service), multi-arch Docker image (distroless).
- CI: fmt, clippy, tests (x86_64 + arm64), feature/no_std builds, MSRV 1.88, rustdoc, cargo-deny, coverage, CodeQL, dependency review, package install tests.
- Release pipeline: tarballs, SBOM, cosign signatures, provenance, signed APT/YUM repos, GHCR/Docker Hub.
- Dual licence MIT OR Apache-2.0, `NOTICE`, `CONTRIBUTING.md`, `ROADMAP.md`.

### Initial broker
- MQTT 3.1/3.1.1/5.0 broker: MQTT 3.1/3.1.1/5.0, TLS/WS/WSS listeners, cluster linking, dynamic ACL, SCRAM enhanced auth,
  rule engine, connectors, Sparkplug B, MCP server.
