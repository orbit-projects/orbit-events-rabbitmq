# Changelog

Notable user-facing changes are recorded here.

## Unreleased

- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.
- Leave completed deliveries unsettled when an acknowledgement fails, allowing broker redelivery
  without repeating the handler in the same callback.
- Fix the CLI connection-check action to construct Core's keyword-only `ControlResult` contract.
