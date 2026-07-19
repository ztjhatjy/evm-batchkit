# evm-batchkit

Async EVM JSON-RPC pool + Multicall3 batching for Python — the small data-plane layer most
on-chain services end up rewriting, extracted from a production liquidation engine that
refreshes 9,000+ lending positions every few seconds.

[![CI](https://github.com/ztjhatjy/evm-batchkit/actions/workflows/ci.yml/badge.svg)](https://github.com/ztjhatjy/evm-batchkit/actions)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)

## Why another RPC wrapper?

Three semantics that generic libraries get wrong, and that production systems live or die by:

1. **Revert ≠ transport error.** `RpcRevert` (the node executed your call and the contract
   said no — a *real answer*) is a different exception from `RpcError` (the network broke).
   Conflating them either hides a bug or verifies a ghost. A revert is never retried on
   another endpoint — it would revert there too, and the retry only adds latency.
2. **Two failure budgets.** `urgent=True` fails over to the next endpoint *immediately*
   (latency-first: trading fire paths). Default mode retries with capped exponential backoff
   (integrity-first: indexing sweeps).
3. **Chain-id gating.** Every endpoint must prove `eth_chainId` once before its answers are
   trusted. A failover endpoint silently pointing at the wrong chain is one of the nastiest
   data corruptors in multi-endpoint setups — this pool refuses to talk to it.

Plus [Multicall3](https://www.multicall3.com/) batching so request-count is decoupled from
item-count: reading 8,000 positions is 20 HTTP requests, not 8,000.

## Install

```bash
pip install evm-batchkit          # or: pip install -e ".[dev]"
```

## Quickstart

```python
import asyncio
from evm_batchkit import RpcPool, Multicall, Call

USDC = "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"
BALANCE_OF = bytes.fromhex("70a08231") + bytes(12) + bytes.fromhex("d8dA6BF26964aF9D7eEd9e03E53415D37aA96045")

async def main():
    rpc = RpcPool([
        "https://eth.drpc.org",
        "https://ethereum-rpc.publicnode.com",
    ], expected_chain_id=1)

    mc = Multicall(rpc, batch_size=400)
    assert await mc.try_verify()                     # bytecode check before trusting the address

    # one HTTP request, two reads; a single revert doesn't fail the batch
    results = await mc.aggregate([
        Call(USDC, BALANCE_OF),
        Call(USDC, bytes.fromhex("313ce567")),        # decimals()
    ])
    for r in results:
        print(r.success, r.data.hex())

    await rpc.aclose()

asyncio.run(main())
```

## API surface

| | |
|---|---|
| `RpcPool(endpoints, expected_chain_id, timeout_s, rate_limit_codes)` | latency-ranked failover pool |
| `pool.call(method, params, urgent=False)` | raw JSON-RPC with the semantics above |
| `pool.eth_call / block_number / get_code / get_logs` | typed conveniences (`get_logs` treats a null result as an **error**, never as "no events") |
| `Multicall(pool, batch_size=400)` | aggregate3 batching |
| `mc.aggregate(calls, block=...)` | ordered results; per-call `allow_failure` |

## Design notes

- Endpoints are ranked by a latency EMA; rate-limited endpoints cool down for 2s instead of
  being hammered; wrong-chain endpoints cool down for 30s.
- One `httpx.AsyncClient` is reused for the pool's lifetime.
- `eth_getLogs` returning `null` raises instead of returning `[]` — silently treating a
  transport anomaly as "no events" loses events. Ask me how I know.

## Tests

Fully offline (fake transport):

```bash
pip install -e ".[dev]" && pytest -q
```

## License

MIT
