## v1.8.2 (2026-12-22)

### Fix

- keep malformed URLs unchanged when redacting config ([#146](https://github.com/fyndiq/confluent_kafka_helpers/pull/146))
- redact credentials in client config logs ([#146](https://github.com/fyndiq/confluent_kafka_helpers/pull/146))

## v1.8.1 (2026-12-11)

### Fix

- **consumer**: align single and batch commit error handling ([#143](https://github.com/fyndiq/confluent_kafka_helpers/pull/143))
- **consumer**: tolerate batch commit errors during rebalances ([#143](https://github.com/fyndiq/confluent_kafka_helpers/pull/143))

## v1.8.0 (2026-12-09)

### Feat

- Add support for batch processing of kafka messages ([#110](https://github.com/fyndiq/confluent_kafka_helpers/pull/110))

## v1.7.6 (2026-12-08)

### Fix

- time out schema registry requests instead of hanging (Refs SEB-91) ([#140](https://github.com/fyndiq/confluent_kafka_helpers/pull/140))

## v1.7.5 (2026-12-08)

### Fix

- **deps**: declare requests and urllib3, which schema_registry imports directly (Refs SEB-91) ([#141](https://github.com/fyndiq/confluent_kafka_helpers/pull/141))

## v1.7.4 (2026-12-08)

### Fix

- retry schema registry register on transient connection errors ([#137](https://github.com/fyndiq/confluent_kafka_helpers/pull/137))

## v1.7.3 (2026-12-01)

### Fix

- spell out the messaging attribute names instead of importing semconv _incubating (SEB-372) ([#125](https://github.com/fyndiq/confluent_kafka_helpers/pull/125))
- upgrade semantic conventions alongside the OpenTelemetry API ([#125](https://github.com/fyndiq/confluent_kafka_helpers/pull/125))
- allow patched OpenTelemetry API versions ([#125](https://github.com/fyndiq/confluent_kafka_helpers/pull/125))

## v1.7.2 (2026-11-24)

### Fix

- add commitizen commit-msg hook ([7c9f33a](https://github.com/fyndiq/confluent_kafka_helpers/commit/7c9f33a242a36ca518b4a6d4c5dd180c641ecd26))

## v1.7.1 (2026-11-23)

### Fix

- **PLA-625**: grant facilitator checks read permission ([#124](https://github.com/fyndiq/confluent_kafka_helpers/pull/124))

## v1.7.0 (2026-11-12)

### Feat

- Add default propagated Kafka headers ([#114](https://github.com/fyndiq/confluent_kafka_helpers/pull/114))

## v1.6.2 (2026-11-06)

### Fix

- **ci**: align release validation with eventsourcing helpers ([#119](https://github.com/fyndiq/confluent_kafka_helpers/pull/119))

## v1.6.1 (2026-11-05)

### Fix

- **ci**: isolate release tests from GitHub runner context ([#118](https://github.com/fyndiq/confluent_kafka_helpers/pull/118))
- **ci**: automate dual PyPI and qlty releases ([#118](https://github.com/fyndiq/confluent_kafka_helpers/pull/118))
