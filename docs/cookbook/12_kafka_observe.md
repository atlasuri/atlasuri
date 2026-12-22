# Verify that an API call publishes a Kafka event

1. Open [the order recipe](../../cookbook/recipes/12_kafka_observe/01_order_created.yaml).
2. Run `atlasuri run --plan cookbook/recipes/12_kafka_observe/01_order_created.yaml`.
3. Check that `order_created` reports one match.
4. Check that `verify_event` receives `evt-123`.

The recipe uses mocks by default. The mock returns one event after 20 milliseconds.
The match rules check the order ID, event type, source header, total, and currency.
The order ID keeps its leading zeros.

Observe steps are skipped when `virtual_users` is greater than one or `config.duration` is set.
Their assertions do not run in those load tests.
Validation and run submission return an `observe_skipped_in_load_test` warning for each affected step.
The Admin UI shows the warning in the run inspector.
Run this recipe as a separate functional test to execute its observe assertion.

## Live test

CAUTION. The live recipe sends a POST request. Use an isolated order service and test topic.

1. Create the topic `orders.events` on the test broker.
2. Set the HTTP endpoint to the test order service.
3. Set the Kafka endpoint to the test broker.
4. Set `mock_strategy` to `disabled`.
5. Optionally run `atlasuri validate --plan cookbook/recipes/12_kafka_observe/01_order_created.yaml --probe`.
6. Run the recipe again.

The probe checks topic metadata without producing or consuming records.
It sends HEAD to the order service. A POST-only service can reject HEAD with HTTP 405.
Kafka producers use the client partitioner. An order can arrive on any partition.

The order service must return HTTP 201 with the order ID.
The service must publish the event and header from the mock.
Atlasuri records each partition offset before the POST request.
The two-second window starts when the request finishes.
The script between the request and the observation uses part of that window.
A second matching event fails the step with status 409 (`failure_class: "business"`).
Broker arm or scan outages fail with status 503 (`failure_class: "system"`, `error_kind: "transport"` or `"timeout"`), which counts toward the system circuit breaker.

For a self-contained live test, run `cargo test --test kafka_observe_container_test` with a Docker-compatible engine.
The test starts Kafka and a local HTTP service.
