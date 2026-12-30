# Security

Use AMQPS for remote broker connections and keep the connection URL in protected configuration or a
secret manager. `RabbitMQConfig` stores the URL as a secret string and omits it from its
representation. The transport does not include broker exception text or message contents in public
transport errors.

Grant the service identity only the exchange and queue permissions it needs. If dead-lettering is
enabled, restrict access to the dead-letter exchange and queues; rejected payloads may contain
sensitive application data. Configure retention and monitoring for those queues.

Follow the repository [security policy](../../SECURITY.md) to report vulnerabilities. This guide
describes adapter behavior and is not an independent security audit.
