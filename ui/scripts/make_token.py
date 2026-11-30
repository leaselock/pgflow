#!/usr/bin/env python3
"""Mint a PostgREST JWT for the pgflow UI (HS256, stdlib only).

usage: make_token.py <role> [--secret SECRET | env PGRST_JWT_SECRET]
                     [--hours N] [--sub NAME]

role: pgflow_viewer | pgflow_operator | pgflow_admin
"""
import argparse, base64, hashlib, hmac, json, os, sys, time

def b64(b: bytes) -> str:
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()

def main():
    p = argparse.ArgumentParser()
    p.add_argument("role", choices=["pgflow_viewer", "pgflow_operator", "pgflow_admin"])
    p.add_argument("--secret", default=os.environ.get("PGRST_JWT_SECRET"))
    p.add_argument("--hours", type=float, default=12)
    p.add_argument("--sub", default=os.environ.get("USER", "pgflow-ui"))
    a = p.parse_args()
    if not a.secret or len(a.secret) < 32:
        sys.exit("JWT secret (>= 32 chars) required via --secret or PGRST_JWT_SECRET")
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    claims = {"role": a.role, "sub": a.sub, "iat": now, "exp": now + int(a.hours * 3600)}
    signing_input = b64(json.dumps(header, separators=(",", ":")).encode()) + "." + \
                    b64(json.dumps(claims, separators=(",", ":")).encode())
    sig = hmac.new(a.secret.encode(), signing_input.encode(), hashlib.sha256).digest()
    print(signing_input + "." + b64(sig))

if __name__ == "__main__":
    main()
