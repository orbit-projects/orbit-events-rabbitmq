# Changelog

Notable user-facing changes are recorded here.

## Unreleased

- Remove checkout paths and source-file listings from public documentation.
- Remove stale local test and build results from the development guide.
- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.
- Leave completed deliveries unsettled when an acknowledgement fails, allowing broker redelivery
  without repeating the handler in the same callback.
- Fix the CLI connection-check action to construct Core's keyword-only `ControlResult` contract.
- Replace source/manifest inventories and generic operations text with the actual RabbitMQ delivery,
  dead-letter, shutdown, and live-check behavior.
