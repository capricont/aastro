# Aastro examples

Run one example at a time with Docker Compose. Each example builds Aastro from this
checkout and uses port `7805` on localhost.

| Example | What it shows |
| --- | --- |
| [Fan-out](../README.md#try-fan-out-with-docker-compose) | Merge responses from two upstreams and return partial data after stopping one. |
| [jq aggregation](jq/) | Shape a custom JSON response and preserve it when an upstream becomes unavailable. |
| [Observability](observability/) | Scrape Prometheus metrics and view traces received by an OpenTelemetry Collector. |
| [JWT authentication](auth/) | Protect a route with the built-in `auth` middleware and test it with a short-lived JWT. |
