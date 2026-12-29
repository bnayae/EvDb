# EvDb

EvDb is an event-sourcing library: business facts are stored as ordered events in streams, and state is derived from them. This glossary also covers Time Travel, the read-only analysis of how a stream's state came to be.

## Language

### Streams and state

**Stream**:
The ordered sequence of events that belong to one entity, identified by its stream type and stream id.
_Avoid_: Aggregate (as a stored thing), entity log

**Offset**:
The position of an event within its stream. Offsets are the only way to name a point in a stream.
_Avoid_: Version, sequence number, index

**View**:
State folded from a stream's events. A stream's state is the set of its views; there is no separate aggregate state.
_Avoid_: Aggregate state, projection, read model

**Snapshot**:
A stored copy of one view's state at a known offset, kept so the view need not be folded from the start. A view accumulates many snapshots over time, one per offset where one was taken.
_Avoid_: Checkpoint (when stored), cache

**Capture Time**:
When an event was added to its stream. This is the time people mean when they ask what happened "at" a moment, as opposed to when the database stored it.
_Avoid_: Timestamp, stored time, event time

**Fold**:
To compute a view's state by applying events in offset order, starting from a snapshot or from empty.
_Avoid_: Rebuild, reduce, rehydrate

### Time Travel

**Time Travel**:
Read-only analysis of a single stream: its events and the states of selected views, from a chosen starting offset onward. It never writes.
_Avoid_: Replay (for the whole feature), debugger, history

**Starting Offset**:
The offset a Time Travel begins at. Everything shown to the person starts there, even though folding may begin earlier.
_Avoid_: Replay point, target, cursor

**Base Snapshot**:
For one selected view, its latest snapshot at or before the Starting Offset. Folding for that view begins there, and the events between it and the Starting Offset are folded but not shown.
_Avoid_: Closest snapshot, seed

**Batch**:
The events a Time Travel returns at once from a given offset onward, of a configurable size (100 by default), together with where the next batch starts.
_Avoid_: Page, chunk, window

**Selected Views**:
The views a Time Travel folds and shows. Choosing fewer views can shorten the fold, because it can begin at the oldest snapshot among those views only.
_Avoid_: Projections, subscriptions

**Locate**:
To find a Starting Offset by searching a stream: by time, by event type, or by the contents of event payloads.
_Avoid_: Query, filter, seek

**Locate Capability**:
Which ways of locating a database supports, and with which indexes. It differs per database, and stronger capability costs indexes and write speed.
_Avoid_: Feature flags, search support
