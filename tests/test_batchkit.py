"""Offline tests: aggregate3 encode/decode round-trip, batching, revert-vs-error semantics,
chain-id gating and urgent failover — all with a fake transport, no network."""
import asyncio
import os
import sys

import pytest
from eth_abi import encode as abi_encode

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from evm_batchkit import Call, Multicall, RpcError, RpcPool, RpcRevert
from evm_batchkit.multicall import _decode_aggregate3, _encode_aggregate3

A = "0x" + "aa" * 20
B = "0x" + "bb" * 20


def test_aggregate3_roundtrip():
    calls = [Call(A, b"\x01\x02"), Call(B, b"", allow_failure=False)]
    encoded = _encode_aggregate3(calls)
    assert encoded.startswith("0x82ad56cb")
    ret = "0x" + abi_encode([("(bool,bytes)[]")], [[(True, b"\xde\xad"), (False, b"")]]).hex()
    out = _decode_aggregate3(ret)
    assert out[0].success and out[0].data == b"\xde\xad"
    assert not out[1].success


class _FakeRpc:
    """Counts eth_call invocations; returns one (bool,bytes) per call in the chunk."""
    def __init__(self):
        self.batches = []

    async def eth_call(self, to, data, block="latest", *, urgent=False):
        # decode how many tuples came in by re-decoding the calldata tail
        from eth_abi import decode as abi_decode
        (tuples,) = abi_decode(["(address,bool,bytes)[]"], bytes.fromhex(data[10:]))
        self.batches.append(len(tuples))
        return "0x" + abi_encode(["(bool,bytes)[]"], [[(True, b"\x01")] * len(tuples)]).hex()

    async def get_code(self, addr, block="latest"):
        return "0x60"


def test_batching_respects_batch_size():
    rpc = _FakeRpc()
    mc = Multicall(rpc, batch_size=3)
    calls = [Call(A, b"") for _ in range(8)]
    out = asyncio.run(mc.aggregate(calls))
    assert len(out) == 8
    assert rpc.batches == [3, 3, 2]                 # request-count decoupled from item-count


class _Transport:
    """Programmable fake endpoint transport for RpcPool via monkeypatched _raw."""
    def __init__(self, behaviors):
        self.behaviors = behaviors                  # url -> callable(method) -> result / raise
        self.calls = []

    async def raw(self, ep, method, params):
        self.calls.append((ep.url, method))
        return self.behaviors[ep.url](method)


def _pool_with(monkeypatch, behaviors, **kw):
    pool = RpcPool(list(behaviors.keys()), **kw)
    t = _Transport(behaviors)
    monkeypatch.setattr(pool, "_raw", t.raw)
    return pool, t


def test_revert_propagates_not_retried(monkeypatch):
    def ep(method):
        if method == "eth_chainId":
            return "0x1"
        raise RpcRevert("execution reverted", data="0x08c379a0")
    pool, t = _pool_with(monkeypatch, {"http://a": ep, "http://b": ep})
    with pytest.raises(RpcRevert):
        asyncio.run(pool.call("eth_call", []))
    # revert must NOT be retried on the second endpoint
    assert sum(1 for _, m in t.calls if m == "eth_call") == 1


def test_urgent_fails_over_to_healthy_endpoint(monkeypatch):
    def bad(method):
        if method == "eth_chainId":
            return "0x1"
        raise RpcError("boom")
    def good(method):
        return "0x1" if method == "eth_chainId" else "0xdeadbeef"
    pool, t = _pool_with(monkeypatch, {"http://bad": bad, "http://good": good})
    out = asyncio.run(pool.call("eth_call", [], urgent=True))
    assert out == "0xdeadbeef"


def test_wrong_chain_endpoint_rejected(monkeypatch):
    def wrong(method):
        return "0x89"                                # polygon pretending to be mainnet
    def right(method):
        return "0x1" if method == "eth_chainId" else "0xok"
    pool, t = _pool_with(monkeypatch, {"http://wrong": wrong, "http://right": right},
                         expected_chain_id=1)
    out = asyncio.run(pool.call("eth_call", [], urgent=True))
    assert out == "0xok"
    # the wrong-chain endpoint never served the real call
    assert ("http://wrong", "eth_call") not in t.calls


def test_get_logs_null_is_error_not_empty(monkeypatch):
    def ep(method):
        if method == "eth_chainId":
            return "0x1"
        return None                                  # transport anomaly
    pool, _ = _pool_with(monkeypatch, {"http://a": ep})
    with pytest.raises(RpcError):
        asyncio.run(pool.get_logs({"fromBlock": "0x1", "toBlock": "0x2"}))
