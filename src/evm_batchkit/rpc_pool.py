"""Async JSON-RPC endpoint pool for EVM chains.

Semantics that matter in production:

* ``RpcError`` (transport / node failure) is distinguishable from ``RpcRevert`` (the node
  executed the call and the contract reverted — a *real answer*). Callers rely on this to
  tell "network broke" from "the contract said no"; conflating the two either hides a bug
  or verifies a ghost.
* The ``urgent`` path fails over to the next endpoint immediately on any transport error
  (latency-first — e.g. a trading fire path). The bulk path retries with capped exponential
  backoff (integrity-first — e.g. indexing sweeps).
* Per-endpoint chain-id gate: every endpoint must prove ``eth_chainId`` once before its
  answers are trusted. A failover endpoint silently pointing at the wrong chain is one of
  the nastiest data corruptors in multi-endpoint setups.
* Endpoints are ranked by a latency EMA, and rate-limited endpoints cool down briefly
  instead of being hammered.
* One ``httpx.AsyncClient`` is reused for the pool's lifetime (never build a session per
  request).
"""
from __future__ import annotations

import asyncio
import time
from typing import Any, Optional

import httpx


class RpcError(Exception):
    """Transport / node failure — retryable; must propagate past 'no result' logic."""


class RpcRevert(Exception):
    """The node executed the call and it reverted — a real answer, not a failure."""

    def __init__(self, message: str, data: Any = None):
        super().__init__(message)
        self.data = data


class _Endpoint:
    __slots__ = ("url", "lat_ema", "ok_chain", "cooldown_until")

    def __init__(self, url: str):
        self.url = url
        self.lat_ema = 0.05           # seconds, exponential moving average
        self.ok_chain = False         # proven correct chain id
        self.cooldown_until = 0.0     # rate-limit backoff timestamp (monotonic)


class RpcPool:
    """A latency-ranked pool of JSON-RPC endpoints with failover.

    Args:
        endpoints: one or more HTTP JSON-RPC URLs.
        expected_chain_id: every endpoint must prove this chain id before use.
        timeout_s: per-request HTTP timeout.
        rate_limit_codes: JSON-RPC error codes treated as rate limiting (cooldown + failover).
    """

    def __init__(
        self,
        endpoints: list[str],
        *,
        expected_chain_id: int = 1,
        timeout_s: float = 8.0,
        rate_limit_codes: Optional[list[int]] = None,
    ):
        if not endpoints:
            raise ValueError("RpcPool needs at least one endpoint")
        self._eps = [_Endpoint(u) for u in endpoints]
        self._chain_id = expected_chain_id
        self._timeout = timeout_s
        self._rl_codes = set(rate_limit_codes or [-32005, 429])
        self._client: Optional[httpx.AsyncClient] = None
        self._id = 0

    def _session(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self._timeout)
        return self._client

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _ranked(self) -> list[_Endpoint]:
        now = time.monotonic()
        live = [e for e in self._eps if e.cooldown_until <= now]
        return sorted(live or self._eps, key=lambda e: e.lat_ema)

    async def _raw(self, ep: _Endpoint, method: str, params: list) -> Any:
        self._id += 1
        payload = {"jsonrpc": "2.0", "id": self._id, "method": method, "params": params}
        t0 = time.monotonic()
        try:
            r = await self._session().post(ep.url, json=payload)
        except (httpx.HTTPError, OSError) as e:
            raise RpcError(f"{ep.url}: {e}") from e
        dt = time.monotonic() - t0
        ep.lat_ema = 0.8 * ep.lat_ema + 0.2 * dt
        if r.status_code == 429:
            ep.cooldown_until = time.monotonic() + 2.0
            raise RpcError(f"{ep.url}: HTTP 429")
        if r.status_code != 200:
            raise RpcError(f"{ep.url}: HTTP {r.status_code}")
        try:
            d = r.json()
        except Exception as e:
            raise RpcError(f"{ep.url}: bad json: {e}") from e
        if "error" in d and d["error"] is not None:
            err = d["error"]
            code = err.get("code")
            if code in self._rl_codes:
                ep.cooldown_until = time.monotonic() + 2.0
                raise RpcError(f"{ep.url}: rate-limited {code}")
            # Execution revert (code 3 / 'revert' in message / carries data) -> RpcRevert;
            # anything else is transport-ish.
            msg = str(err.get("message", ""))
            if code == 3 or "revert" in msg.lower() or err.get("data") is not None:
                raise RpcRevert(msg, err.get("data"))
            raise RpcError(f"{ep.url}: rpc error {code} {msg}")
        return d.get("result")

    async def _ensure_chain(self, ep: _Endpoint) -> None:
        if ep.ok_chain:
            return
        cid = await self._raw(ep, "eth_chainId", [])
        got = int(cid, 16)
        if got != self._chain_id:
            ep.cooldown_until = time.monotonic() + 30.0
            raise RpcError(f"{ep.url}: wrong chain {got} != {self._chain_id}")
        ep.ok_chain = True

    async def call(self, method: str, params: list, *, urgent: bool = False, tries: int = 5) -> Any:
        """Issue one JSON-RPC call with failover.

        ``urgent=True``: fail over to the next endpoint immediately (latency-first).
        ``urgent=False``: retry rounds with capped exponential backoff (integrity-first).
        ``RpcRevert`` always propagates immediately — a revert on one endpoint is a revert
        everywhere; retrying it elsewhere would only add latency.
        """
        last: Optional[Exception] = None
        attempt = 0
        while attempt < tries:
            eps = self._ranked()
            for ep in eps:
                try:
                    if not ep.ok_chain:
                        await self._ensure_chain(ep)
                    return await self._raw(ep, method, params)
                except RpcRevert:
                    raise
                except RpcError as e:
                    last = e
                    if urgent:
                        continue   # next endpoint immediately, no sleep
            attempt += 1
            if not urgent:
                await asyncio.sleep(min(0.2 * (2 ** min(attempt, 8)), 5.0))
        raise RpcError(f"all endpoints failed for {method}: {last}")

    # -- convenience wrappers -------------------------------------------------
    async def block_number(self, urgent: bool = False) -> int:
        return int(await self.call("eth_blockNumber", [], urgent=urgent), 16)

    async def eth_call(self, to: str, data: str, block: str = "latest", *, urgent: bool = False) -> str:
        return await self.call("eth_call", [{"to": to, "data": data}, block], urgent=urgent)

    async def get_code(self, addr: str, block: str = "latest") -> str:
        return await self.call("eth_getCode", [addr, block])

    async def get_logs(self, params: dict) -> list:
        res = await self.call("eth_getLogs", [params])
        if not isinstance(res, list):
            # A null / non-array result is a transport anomaly, NOT "no events".
            # Treating it as an empty list silently loses events.
            raise RpcError(f"eth_getLogs returned non-array: {type(res)}")
        return res
