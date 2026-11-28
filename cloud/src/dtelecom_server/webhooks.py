"""Authenticate signed node webhook deliveries using their exact body bytes."""

import base64
import hashlib
import hmac
import json
import os
from collections.abc import Awaitable, Callable
from typing import Self

import base58
import httpx
import jwt
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from google.protobuf.json_format import ParseDict

from .wire import WebhookEvent


class TokenVerifier:
    def __init__(self, public_key: str):
        self.issuer = public_key
        self.key = Ed25519PublicKey.from_public_bytes(base58.b58decode(public_key))

    def verify(self, token: str) -> dict:
        return jwt.decode(
            token,
            self.key,
            algorithms=["EdDSA"],
            issuer=self.issuer,
            leeway=60,
            options={"verify_aud": False, "require": ["iss"]},
        )


class SolanaNodeRegistry:
    def __init__(
        self,
        *,
        authority: str | None = None,
        program: str | None = None,
        rpc_url: str | None = None,
        http_client: httpx.AsyncClient | None = None,
    ):
        from solders.pubkey import Pubkey

        self.program = Pubkey.from_string(
            program
            or os.environ.get("SOLANA_CONTRACT_ADDRESS")
            or "E2FcHsC9STeB6FEtxBKGAwMTX7cbfYMyjSHKs4QbBAmh"
        )
        parent = Pubkey.from_string(
            authority
            or os.environ.get("SOLANA_REGISTRY_AUTHORITY")
            or "6KVRs6Yr2oYzddepFdtWrFmVq8sgELcXzbUy7apwuQX4"
        )
        self.registry, _ = Pubkey.find_program_address(
            [bytes(parent), b"dtel-nodes"], self.program
        )
        self.rpc_url = (
            rpc_url
            or os.environ.get("SOLANA_NETWORK_HOST_HTTP")
            or "https://api.mainnet-beta.solana.com"
        )
        self._owned = http_client is None
        self.http = (
            http_client if http_client is not None else httpx.AsyncClient(timeout=10)
        )

    async def contains(self, issuer: str) -> bool:
        from solders.pubkey import Pubkey

        key = Pubkey.from_string(issuer)
        address, _ = Pubkey.find_program_address(
            [bytes(key), bytes(self.registry)], self.program
        )
        params = [str(address), {"encoding": "base64", "commitment": "finalized"}]
        response = await self.http.post(
            self.rpc_url,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getAccountInfo",
                "params": params,
            },
            follow_redirects=False,
        )
        response.raise_for_status()
        payload = response.json()
        if "error" in payload:
            raise RuntimeError("could not verify the webhook issuer with the registry")
        account = payload["result"]["value"]
        if not account or account["owner"] != str(self.program):
            return False
        blob = base64.b64decode(account["data"][0], validate=True)
        discriminator = hashlib.sha256(b"account:NodeEntry").digest()[:8]
        return len(blob) == 334 and blob[:72] == discriminator + bytes(
            self.registry
        ) + bytes(key)

    async def aclose(self) -> None:
        if self._owned:
            await self.http.aclose()


class WebhookReceiver:
    """Accepts raw POST bytes and the Authorization header. Owns its default registry connection."""

    def __init__(
        self, *, registered_node: Callable[[str], Awaitable[bool]] | None = None
    ):
        self.registry: SolanaNodeRegistry | None = None
        if registered_node is None:
            self.registry = SolanaNodeRegistry()
            registered_node = self.registry.contains
        self.registered_node = registered_node

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self.registry is not None:
            await self.registry.aclose()

    @staticmethod
    def decode(body: bytes | str) -> WebhookEvent:
        """Parse an event without authenticating it."""
        return ParseDict(json.loads(body), WebhookEvent(), ignore_unknown_fields=True)

    async def receive(self, body: bytes | str, authorization: str) -> WebhookEvent:
        if not authorization:
            raise ValueError("missing webhook Authorization")
        raw = body.encode("utf-8") if isinstance(body, str) else body
        token = authorization.removeprefix("Bearer ")
        issuer = jwt.decode(token, options={"verify_signature": False}).get("iss")
        if not isinstance(issuer, str) or not issuer:
            raise ValueError("missing webhook issuer")
        claims = TokenVerifier(issuer).verify(token)
        checksum = base64.b64encode(hashlib.sha256(raw).digest()).decode("ascii")
        claim = claims.get("sha256")
        if not isinstance(claim, str) or not hmac.compare_digest(checksum, claim):
            raise ValueError("webhook body checksum mismatch")
        if not await self.registered_node(issuer):
            raise ValueError("unknown webhook signer")
        return self.decode(raw)
