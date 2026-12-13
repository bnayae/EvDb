# TODO — follow-ups

Work noticed and deferred on purpose.

- **Typed feature-flags accessor over event headers.** Add a typed `FeatureFlags`
  view on `EvDbEventHeaders` (`IEvDbEventMeta.Headers`, 5.1.0), so code reads and
  stamps flags without hand-written header keys. Blocked on parity with
  [eventualize-js](https://github.com/outsidenote/eventualize-js). As of Dec 2026
  the JS repo has no feature flags on any branch, and its `EvDbEvent` has no
  headers map yet. Design both together, or port the JS design once it exists.
  Open questions: the key convention (one key per flag, such as `ff.<name>`, or
  one key holding a JSON list), value types (on/off only, or variants), and
  whether flags should reach outbox messages (they don't carry headers today).

- **Time-travel replay, analysis viewer & backend (DRAFT spec).** Parity with
  eventualize's replay, adapted to EvDb's .NET patterns. Event and view diff, a
  generic React component (dashboards, MCP apps), a backend with stream
  discovery, and vector-embedding search where the storage supports it (Postgres
  first). Not brainstormed yet. See
  [docs/superpowers/specs/2026-12-13-time-travel-replay-design.md](docs/superpowers/specs/2026-12-13-time-travel-replay-design.md).

- **OpenTelemetry analysis backend.** A dedicated backend for OTel data, so
  analysis can combine event time-travel with traces, logs and metrics. This is a
  separate task from the time-travel spec above, but that design should leave
  correlation hooks for it. The final target for both is MCP exposure for agent
  users.
