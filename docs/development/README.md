# Orbit Events RabbitMQ: development

This package declares support for `>=3.11,<3.15` in `pyproject.toml`. That declaration is distinct from evidence that hosted CI ran.

Use the checks for each language manifest present in this repository:

### Python package

```bash
python -m pip install -e '.[dev]' build
pytest
ruff check src tests
ruff format --check src tests
mypy
python -m pip install --upgrade 'setuptools>=84.1.0'
pip-audit --skip-editable --progress-spinner off
```

Optional SDKs and live-service tests are described by the package README. Do not run an opt-in live test against a shared or production service unless its own documentation explicitly supports that use.

## Contribution expectations

Add focused regression coverage for behavior changes. Update the README and relevant guide when a contract, configuration option, security property, lifecycle rule, or operational assumption changes. Report the exact versions and services exercised; local checks do not imply hosted CI or release validation.

The unit suite uses fake RabbitMQ clients for deterministic publish, consumer, and lifecycle cases.
It does not establish broker topology, TLS credentials, publisher confirms on a live broker, or
hosted CI status. Use hosted workflow results for CI status and record broker versions and topology
for provider-backed checks.

The opt-in live integration at `tests/integration/test_rabbitmq_live.py` uses the real `aio-pika`
transport. It requires `ORBIT_RABBITMQ_URL` pointing to an isolated, disposable RabbitMQ vhost.
Run it explicitly with `pytest -m live tests/integration/test_rabbitmq_live.py`; without the URL
it is skipped. The check creates a uniquely named durable exchange and queue. Delete the disposable
vhost after the check to remove those resources. Never point it at a shared or production vhost.

## Release readiness

Before publishing, align the package version and alpha status in `pyproject.toml`, `CHANGELOG.md`,
and release notes. Build and inspect the wheel and source distribution, confirming the transport,
plugin entry points, dependency metadata, license, and typing marker are included. CI installs each
built archive into a separate temporary target without resolving dependencies and verifies the
import comes from that target. Verify clean installation against supported Orbit Core, Orbit Events,
and `aio-pika` versions, and ensure the declared CPython 3.11–3.14 range matches hosted CI.

Review delivery changes against the README and operations guide. Check that publishing remains
persistent, mandatory, routed through publisher confirms, and that consumer acknowledgements remain
manual and follow successful handler completion. Verify retry count and delay are bounded, and
confirm exhausted messages are rejected without requeue. Explain the configured dead-letter
exchange behavior, including that RabbitMQ discards rejected messages when no dead-letter exchange
is configured. Do not imply that confirms plus manual acknowledgements provide exactly-once
processing: connection loss can make outcomes ambiguous and lead to duplicates, so handler
idempotency remains an application concern.

For changes to topology, verify durable exchange and queue declarations, routing keys, competing
consumer behavior within a queue, and duplicate-handler rejection. Keep DLX/queue provisioning,
permissions, backups, TLS, monitoring, retention, and deployment health as operator responsibilities;
the adapter does not provision dead-letter queues or an outbox.

Separate fake-client and hosted CI evidence from live RabbitMQ validation. Any provider-backed
release check should record the RabbitMQ version, vhost and topology, TLS/auth setup, publisher
confirm behavior, retry/rejection scenarios, dead-letter configuration, and failure cases during
connection loss. Fake clients do not establish broker behavior; identify live scenarios that were
not exercised in release notes.
