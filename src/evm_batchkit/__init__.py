"""evm-batchkit: async EVM JSON-RPC pool + Multicall3 batching."""
from .multicall import MULTICALL3, Call, Multicall, Result
from .rpc_pool import RpcError, RpcPool, RpcRevert

__all__ = ["RpcPool", "RpcError", "RpcRevert", "Multicall", "Call", "Result", "MULTICALL3"]
__version__ = "0.1.0"
