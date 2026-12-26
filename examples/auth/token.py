import base64
import hashlib
import hmac
import json
import time


def base64url(value):
    return base64.urlsafe_b64encode(value).rstrip(b"=")


issued_at = int(time.time())
header = {"alg": "HS256", "typ": "JWT"}
claims = {
    "iss": "https://issuer.example.test",
    "aud": "aastro-example",
    "sub": "demo-user",
    "iat": issued_at,
    "exp": issued_at + 300,
}
secret = b"aastro-auth-example-key-32-bytes!"
payload = b".".join(base64url(json.dumps(value).encode()) for value in (header, claims))
signature = base64url(hmac.digest(secret, payload, hashlib.sha256))
print((payload + b"." + signature).decode())
