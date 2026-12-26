# Observability

Aastro serves Prometheus metrics on its admin port and sends traces over OTLP/HTTP
to an OpenTelemetry Collector. The Collector prints the spans to its log.

Run this from the repository root.

```bash
cd examples/observability
docker compose up -d --build --wait

curl -fsS --retry 5 --retry-connrefused http://127.0.0.1:7805/api/hello
curl -fsS http://127.0.0.1:7806/metrics | grep '^aastro_requests_total{'
docker compose logs --follow collector
```

Look for `aastro.request` and `aastro.upstream` spans under the service name
`aastro-observability-example`. Aastro batches traces at one-second intervals in
this example. Press Ctrl-C to leave the logs, then run `docker compose down`.
