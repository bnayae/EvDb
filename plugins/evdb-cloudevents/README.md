# evdb-cloudevents

A Claude Code skill that helps you publish **CloudEvents** (CNCF, baseline v1.0.2, `specversion` `1.0`) from an application built on **EvDb**:

- maps EvDb **outbox messages** to CloudEvents attributes (CloudEvents never come from stream events);
- configures the transport: a custom EvDb sink publisher (Kafka, HTTP) or Debezium CDC on the outbox table;
- answers "what is attribute X?" from the CloudEvents spec;
- checks whether a newer CloudEvents release exists and offers to adapt.

## Install

```text
/plugin marketplace add bnayae/EvDb
/plugin install evdb-cloudevents@evdb
```

Or copy `skills/evdb-cloudevents/` into your project's `.claude/skills/`.
