"""Read many ERC-20 balances in one Multicall3 request.

Run: python examples/read_positions.py
"""
import asyncio

from evm_batchkit import Call, Multicall, RpcPool

USDC = "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"
HOLDERS = [
    "0xd8dA6BF26964aF9D7eEd9e03E53415D37aA96045",   # vitalik.eth
    "0x47ac0Fb4F2D84898e4D9E7b4DaB3C24507a6D503",   # binance
]


def balance_of(addr: str) -> bytes:
    return bytes.fromhex("70a08231") + bytes(12) + bytes.fromhex(addr[2:])


async def main() -> None:
    rpc = RpcPool(["https://eth.drpc.org"], expected_chain_id=1)
    mc = Multicall(rpc)
    res = await mc.aggregate([Call(USDC, balance_of(h)) for h in HOLDERS])
    for holder, r in zip(HOLDERS, res):
        print(holder, int.from_bytes(r.data) / 1e6 if r.success else "call reverted")
    await rpc.aclose()


asyncio.run(main())
