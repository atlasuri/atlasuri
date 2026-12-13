# Verify that an API call publishes a Kafka event

1. Open [the order recipe](../../cookbook/recipes/12_kafka_observe/01_order_created.yaml).
2. Run `evento run --plan cookbook/recipes/12_kafka_observe/01_order_created.yaml`.
3. Check that `order_created` reports one match.
4. Check that `verify_event` receives `evt-123`.

The recipe uses mocks by default. The mock returns one event after 20 milliseconds.
The match rules check the order ID, event type, source header, total, and currency.
The order ID keeps its leading zeros.

## Live test

CAUTION. The live recipe sends a POST request. Use an isolated order service and test topic.

1. Create the topic `orders.events` on the test broker.
2. Set the HTTP endpoint to the test order service.
3. Set the Kafka endpoint to the test broker.
4. Set `mock_strategy` to `disabled`.
5. Run the recipe again.

The order service must return HTTP 201 with the order ID.
The service must publish the event and header from the mock.
Evento records each partition offset before the POST request.
The two-second window starts when the request finishes.
The script between the request and the observation uses part of that window.
A second matching event fails the step with status 409.

For a self-contained live test, run `cargo test --test kafka_observe_container_test` with a Docker-compatible engine.
The test starts Kafka and a local HTTP service.
