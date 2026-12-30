# Development

This package supports CPython 3.11 through 3.14. From the package directory, install the development
extras and run the local checks:

```bash
python -m pip install -e '.[dev]'
pytest
ruff check src tests
ruff format --check src tests
mypy
```

## Live RabbitMQ check

The unit suite uses deterministic client doubles for adapter logic. It does not establish broker
topology, TLS, or publisher-confirm behavior against a server. The opt-in integration check uses the
real `aio-pika` transport:

```bash
# Set ORBIT_RABBITMQ_URL from your protected test configuration.
pytest -q -m live
```

Use a disposable RabbitMQ vhost. The check creates a uniquely named durable exchange and queue;
remove the vhost afterward. Do not use a shared or production vhost. This check covers publish and
consume only, not TLS policy, failover, retry exhaustion, or dead-letter routing.

Report local checks, hosted CI, and live broker evidence separately. CI does not prove behavior
against a deployed broker.
