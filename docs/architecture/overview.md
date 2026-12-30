# Architecture and delivery

`orbit-events-rabbitmq` implements Orbit Core's event transport over RabbitMQ's topic exchange. It is
an optional adapter; Core does not depend on the AMQP client. The adapter declares the configured
durable exchange and one durable queue per event subscription. Replicas using the same queue share
deliveries.

Messages use persistent CloudEvents 1.0 structured JSON. Publishing uses mandatory routing and
publisher confirms. Consumers use manual acknowledgements: a successful handler is acknowledged,
while a failed handler is retried locally up to the configured limit and then rejected without
requeue. An operator-configured dead-letter exchange can retain rejected messages; without one,
RabbitMQ discards them.

Delivery is at least once. Connection loss can make publish or acknowledgement results ambiguous,
so handler effects may be repeated. If acknowledgement fails after the handler returns, the callback
leaves the delivery unsettled and relies on broker redelivery instead of invoking the handler again
in that callback. The adapter does not provide an outbox, schema registry, or exactly-once processing.
