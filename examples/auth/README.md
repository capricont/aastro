# JWT authentication

The built-in `auth` middleware verifies the bearer token's signature, issuer,
audience, and expiry before forwarding the request. This example uses a public
demo signing key. Use your own identity provider and signing keys in deployed environments.

Run this from the repository root.

```bash
cd examples/auth
docker compose up -d --build --wait

curl -i --retry 5 --retry-connrefused http://127.0.0.1:7805/api/private
token=$(python3 token.py)
curl -i -H "Authorization: Bearer $token" http://127.0.0.1:7805/api/private

docker compose down
```

The first request returns `401 Unauthorized` with a `WWW-Authenticate` challenge.
The second returns `200 OK` with `{"message":"authenticated"}`. `token.py` uses
Python 3's standard library and issues a token valid for five minutes.
