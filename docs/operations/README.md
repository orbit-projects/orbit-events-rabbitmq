# Operations

## Broker setup

Provide an AMQP or AMQPS URL through protected application configuration. Use TLS for remote
connections and a least-privilege broker account. The adapter declares a durable topic exchange and
durable queues named from the configured queue prefix and event name. Provision permissions for
those resources before startup.

When rejected messages must be retained, configure a dead-letter exchange and the required queue
bindings in RabbitMQ. The adapter sets the queue's dead-letter exchange argument but does not create
the dead-letter exchange or its queues. Without a configured dead-letter exchange, exhausted or
invalid deliveries are discarded by RabbitMQ.

## Delivery and shutdown

Publishing uses persistent messages, mandatory routing, and publisher confirms. Consumers use manual
acknowledgements and retry handler failures a bounded number of times with a bounded delay. A
successful handler is acknowledged. An exhausted handler is rejected without requeue. If ack fails
after handler completion, the transport leaves the delivery unsettled so the broker can redeliver;
the handler is not repeated within that callback.

The Core plugin closes consumer channels and the shared connection during shutdown. If cleanup
fails, the transport retains the resource state for a later close attempt. Delivery remains at least
once, so handlers should be idempotent.

## Provider verification

The opt-in integration check uses a real RabbitMQ vhost and creates a uniquely named durable exchange
and queue. Use a disposable vhost and remove it after the check. Deterministic client tests cover
adapter behavior; they do not establish broker deployment, TLS, failover, or dead-letter behavior.
