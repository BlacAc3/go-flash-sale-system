#!/usr/bin/env python3
"""Print an HS256 JWT the API gateway accepts (dev only, stdlib only).

Usage: scripts/make-token.py [user_id] [ttl_seconds]
The secret comes from $JWT_SECRET and defaults to the one in build/docker-compose.yml.
"""
import base64, hashlib, hmac, json, os, sys, time

def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

user_id = sys.argv[1] if len(sys.argv) > 1 else "user-1"
ttl = int(sys.argv[2]) if len(sys.argv) > 2 else 3600
secret = os.environ.get("JWT_SECRET", "super-secret-flash-sale-key").encode()

header = b64(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
payload = b64(json.dumps({"user_id": user_id, "exp": int(time.time()) + ttl}).encode())
signature = b64(hmac.new(secret, f"{header}.{payload}".encode(), hashlib.sha256).digest())
print(f"{header}.{payload}.{signature}")
