"""Multicall3 batching: decouple request-count from item-count.

Multicall3 lives at the same canonical address on Ethereum mainnet and most EVM chains:
``0xcA11bde05977b3631167028862bE2a173976CA11`` — still, verify ``getCode`` at boot on any
new chain before trusting it (``Multicall.try_verify``).
"""
from __future__ import annotations

from dataclasses import dataclass

from eth_abi import decode as abi_decode
from eth_abi import encode as abi_encode

from .rpc_pool import RpcPool

MULTICALL3 = "0xcA11bde05977b3631167028862bE2a173976CA11"
_AGGREGATE3 = "0x82ad56cb"   # aggregate3((address,bool,bytes)[])


@dataclass(frozen=True)
class Call:
    target: str
    data: bytes            # raw calldata
    allow_failure: bool = True


@dataclass(frozen=True)
class Result:
    success: bool
    data: bytes


def _encode_aggregate3(calls: list[Call]) -> str:
    tuples = [(c.target, c.allow_failure, c.data) for c in calls]
    body = abi_encode(["(address,bool,bytes)[]"], [tuples])
    return _AGGREGATE3 + body.hex()


def _decode_aggregate3(ret: str) -> list[Result]:
    raw = bytes.fromhex(ret[2:] if ret.startswith("0x") else ret)
    (out,) = abi_decode(["(bool,bytes)[]"], raw)
    return [Result(success=bool(s), data=bytes(d)) for (s, d) in out]


class Multicall:
    """Batch many ``eth_call`` reads into few Multicall3 ``aggregate3`` requests."""

    def __init__(self, rpc: RpcPool, batch_size: int = 400, address: str = MULTICALL3):
        self.rpc = rpc
        self.batch_size = batch_size
        self.address = address

    async def try_verify(self) -> bool:
        """True iff the multicall address has bytecode on this chain."""
        code = await self.rpc.get_code(self.address)
        return bool(code) and code != "0x"

    async def aggregate(self, calls: list[Call], *, block: str = "latest", urgent: bool = False) -> list[Result]:
        """Run all calls, batched. Results come back in the same order as ``calls``.

        A single call's revert does NOT fail its batch (``allow_failure=True`` per call);
        a transport error propagates as ``RpcError`` so the caller never mistakes
        "the network broke" for "everything reverted".
        """
        results: list[Result] = []
        for i in range(0, len(calls), self.batch_size):
            chunk = calls[i : i + self.batch_size]
            data = _encode_aggregate3(chunk)
            ret = await self.rpc.eth_call(self.address, data, block, urgent=urgent)
            results.extend(_decode_aggregate3(ret))
        return results
