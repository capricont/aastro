# jq aggregation

Two stub upstreams return a customer profile and an order list. The gateway uses
`jq` to select the customer name and count the orders.

Run this from the repository root.

```bash
cd examples/jq
docker compose up -d --build --wait
curl -i --retry 5 --retry-connrefused http://127.0.0.1:7805/api/customer

docker compose stop orders
curl -i http://127.0.0.1:7805/api/customer

docker compose down
```

The first request returns `200 OK` with `{"customer":"Ada","order_count":2}`.
The second returns `200 OK` with `Result-Partial: ?1` and
`{"customer":"Ada","order_count":null}`. With `best_effort: true`, the failing
upstream is absent from the `jq` input. A successful empty order list gives `0`.
