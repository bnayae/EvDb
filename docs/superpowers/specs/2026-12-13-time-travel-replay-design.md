# Time-Travel Replay, Analysis Viewer & Backend — DRAFT

> **Status: DRAFT / TODO. Not brainstormed yet.**
> This file records the requirements as first stated (2026-12-13). Another
> feature goes first. Brainstorming, grilling and design decisions come later.
> Nothing here is decided: wording such as "should" means "stated intent".

## Goal

Event and flow analysis for EvDb streams: replay a stream through time, see how
state and views changed, and compare any two points. Delivered as a .NET
backend plus a reusable React component. Later it will also be exposed to
agents (MCP).

## Scope (stated requirements)

### 1. Time-travel replay: parity with eventualize

- Feature parity with the time-travel (replay) capability in
  [outsidenote/eventualize](https://github.com/outsidenote/eventualize).
- Adapt it to .NET idioms and **reuse the patterns EvDb already uses**
  (source generators, `IEvDb*` abstractions, storage adapters, views and
  snapshots), not a straight port.
- Replay a stream up to a given event, offset or point in time, and rebuild
  the view and aggregate state at that point.

### 2. Diff

- Diff between **two events** (payloads and metadata).
- Diff of **view state** between two points in the stream.

### 3. React component: general purpose, not a sample

- The UI in eventualize-js is **one specific example**. This one must be a
  **generic, reusable component** (or a set of components) for:
  - dashboards
  - MCP apps
  - other UI hosts
- Features: time-travel scrubbing and replay, event diff, view diff, event and
  flow inspection.
- Decoupled from any one host or transport: it talks to the backend through a
  defined contract.

### 4. Backend for the viewer

- Endpoints and services that serve replay, diff and view state to the
  component, and later to MCP.
- **Stream discovery:** find streams to analyze (search or filter by stream
  type, id, time range, event types, and so on), not only open a known stream
  id.

### 5. Embedding vector search (where the storage supports it)

- Add vector-embedding search to analysis and discovery on databases that
  support it, such as **Postgres (pgvector)**.
- Storage adapters without vector support (for example, SQL Server and MongoDB,
  to be confirmed) **ignore it** and degrade gracefully.
- To decide later: what gets embedded (event payloads, views, stream
  summaries), the embedding provider, and when embedding happens (at write time
  or in the background).

## Out of scope for now: future direction

- **OpenTelemetry backend (separate task).** A dedicated backend for OTel data,
  so analysis can **combine event time-travel with OTel traces, logs and
  metrics** (for example, correlating an event with the trace that produced it).
  The design here should not block that. Keep correlation hooks (trace and span
  ids on events, if present) in mind. Tracked separately in `TODO.md`.
- **Agentic exposure (final target).** Expose replay, diff, discovery and
  search through **MCP** (or something similar) for agent users. The backend
  contract should be shaped so that it maps cleanly onto MCP tools.

## Open questions for the brainstorm (placeholder)

- What exactly does eventualize's replay do today? Run a parity audit against
  the repo before designing.
- Where does the backend live? A new package (such as
  `EvDb.Analysis` / `EvDb.TimeTravel`), ASP.NET Core endpoints, or both?
- How does the component get packaged and distributed (npm package, framework
  coupling, theming)? Does it live in this repo or in eventualize-js?
- How do we keep replay of large streams fast (snapshots as checkpoints,
  paging)?
- Who can see which streams (authorization and multi-tenancy)?
- Is the vector-search abstraction a capability interface on the storage
  adapter or a separate index?
- Should the contract be designed MCP-first so the UI and agents share it?
