#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
from collections import Counter, deque
import csv
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import time
from typing import Any

from dotenv import load_dotenv
import httpx
from rich.console import Console
from rich.table import Table

load_dotenv()
console = Console()

STATE_DIR = Path.home() / ".macrypto"
CACHE_DIR = STATE_DIR / "cache"
TAGS_FILE = STATE_DIR / "tags.json"

BLOCKSCOUT_V2: dict[str, str] = {
    "ethereum": "https://eth.blockscout.com/api/v2",
    "bsc": "https://bsc.blockscout.com/api/v2",
    "polygon": "https://polygon.blockscout.com/api/v2",
    "arbitrum": "https://arbitrum.blockscout.com/api/v2",
    "optimism": "https://optimism.blockscout.com/api/v2",
    "base": "https://base.blockscout.com/api/v2",
    "ethereum-classic": "https://etc.blockscout.com/api/v2",
}

COSMOS_REST: dict[str, tuple[str, str]] = {
    "cosmos": ("https://rest.cosmos.directory/cosmoshub", "uatom"),
    "injective": ("https://rest.cosmos.directory/injective", "inj"),
    "celestia": ("https://rest.cosmos.directory/celestia", "utia"),
}


@dataclass(frozen=True)
class AssetSpec:
    code: str
    symbol: str
    network: str
    family: str
    decimals: int = 8
    contract: str | None = None


ASSETS: dict[str, AssetSpec] = {
    "BTC": AssetSpec("BTC", "BTC", "bitcoin", "utxo", 8),
    "LTC": AssetSpec("LTC", "LTC", "litecoin", "utxo", 8),
    "DOGE": AssetSpec("DOGE", "DOGE", "dogecoin", "utxo", 8),
    "BCH": AssetSpec("BCH", "BCH", "bitcoin-cash", "utxo", 8),
    "DASH": AssetSpec("DASH", "DASH", "dash", "utxo", 8),
    "ZEC": AssetSpec("ZEC", "ZEC", "zcash", "utxo", 8),
    "ETC": AssetSpec("ETC", "ETC", "ethereum-classic", "evm", 18),
    "KAS": AssetSpec("KAS", "KAS", "kaspa", "general", 8),
    "ETH": AssetSpec("ETH", "ETH", "ethereum", "evm", 18),
    "BNB": AssetSpec("BNB", "BNB", "bsc", "evm", 18),
    "POL": AssetSpec("POL", "POL", "polygon", "evm", 18),
    "MATIC": AssetSpec("MATIC", "MATIC", "polygon", "evm", 18),
    "ARB": AssetSpec("ARB", "ETH", "arbitrum", "evm", 18),
    "OP": AssetSpec("OP", "ETH", "optimism", "evm", 18),
    "BASE": AssetSpec("BASE", "ETH", "base", "evm", 18),
    "AVAX": AssetSpec("AVAX", "AVAX", "avalanche", "evm", 18),
    "FTM": AssetSpec("FTM", "FTM", "fantom", "evm", 18),
    "CELO": AssetSpec("CELO", "CELO", "celo", "evm", 18),
    "GLMR": AssetSpec("GLMR", "GLMR", "moonbeam", "evm", 18),
    "CRO": AssetSpec("CRO", "CRO", "cronos", "evm", 18),
    "KAVA": AssetSpec("KAVA", "KAVA", "kava", "evm", 18),
    "USDT_ERC20": AssetSpec("USDT_ERC20", "USDT", "ethereum", "evm", 6, "0xdAC17F958D2ee523a2206206994597C13D831ec7"),
    "USDC_ERC20": AssetSpec("USDC_ERC20", "USDC", "ethereum", "evm", 6, "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"),
    "USDT_BEP20": AssetSpec("USDT_BEP20", "USDT", "bsc", "evm", 18, "0x55d398326f99059fF775485246999027B3197955"),
    "USDC_BEP20": AssetSpec("USDC_BEP20", "USDC", "bsc", "evm", 18, "0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d"),
    "USDT_TRC20": AssetSpec("USDT_TRC20", "USDT", "tron", "tron", 6, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"),
    "TRX": AssetSpec("TRX", "TRX", "tron", "tron", 6),
    "LINK": AssetSpec("LINK", "LINK", "ethereum", "evm", 18, "0x514910771AF9Ca656af840dff83E8264EcF986CA"),
    "UNI": AssetSpec("UNI", "UNI", "ethereum", "evm", 18, "0x1f9840a85d5aF5bf1D1762F925BDADdC4201F984"),
    "SHIB": AssetSpec("SHIB", "SHIB", "ethereum", "evm", 18, "0x95aD61b0a150d79219dCF64E1E6Cc01f0B64C4cE"),
    "PEPE": AssetSpec("PEPE", "PEPE", "ethereum", "evm", 18, "0x6982508145454Ce325dDbE47a25d4ec3d2311933"),
    "SOL": AssetSpec("SOL", "SOL", "solana", "solana", 9),
    "USDC_SOL": AssetSpec("USDC_SOL", "USDC", "solana", "solana", 6, "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"),
    "TON": AssetSpec("TON", "TON", "ton", "ton", 9),
    "USDT_TON": AssetSpec("USDT_TON", "USDT", "ton", "ton", 6, "EQCxE6mUtQJKFnGfaROTKOt1lZbDiiX1kCixRv7Nw2Id_sDs"),
    "XRP": AssetSpec("XRP", "XRP", "xrpl", "ripple", 6),
    "XLM": AssetSpec("XLM", "XLM", "stellar", "stellar", 7),
    "ADA": AssetSpec("ADA", "ADA", "cardano", "cardano", 6),
    "DOT": AssetSpec("DOT", "DOT", "polkadot", "substrate", 10),
    "ATOM": AssetSpec("ATOM", "ATOM", "cosmos", "cosmos", 6),
    "INJ": AssetSpec("INJ", "INJ", "injective", "cosmos", 18),
    "TIA": AssetSpec("TIA", "TIA", "celestia", "cosmos", 6),
    "SUI": AssetSpec("SUI", "SUI", "sui", "general", 9),
    "APT": AssetSpec("APT", "APT", "aptos", "general", 8),
    "NEAR": AssetSpec("NEAR", "NEAR", "near", "general", 24),
    "ALGO": AssetSpec("ALGO", "ALGO", "algorand", "general", 6),
    "FIL": AssetSpec("FIL", "FIL", "filecoin", "general", 18),
}


def get_asset(code: str) -> AssetSpec:
    key = code.strip().upper()
    if key not in ASSETS:
        raise ValueError(f"Неподдерживаемый актив '{code}'. Доступно: {', '.join(sorted(ASSETS.keys()))}")
    return ASSETS[key]


def detect_network_candidates(address: str) -> list[str]:
    addr = address.strip()
    matches: list[str] = []
    if re.fullmatch(r"0x[a-fA-F0-9]{40}", addr):
        matches.extend(["ETH", "BNB", "POL", "ARB", "OP", "BASE", "AVAX", "FTM", "CELO", "GLMR", "CRO", "KAVA", "ETC", "USDT_ERC20", "USDC_ERC20", "USDT_BEP20"])
    if re.fullmatch(r"T[1-9A-HJ-NP-Za-km-z]{33}", addr):
        matches.extend(["TRX", "USDT_TRC20"])
    if re.fullmatch(r"(bc1|[13])[a-zA-HJ-NP-Z0-9]{25,62}", addr):
        matches.append("BTC")
    if re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{32,44}", addr) and not addr.startswith("T"):
        matches.extend(["SOL", "USDC_SOL"])
    if re.fullmatch(r"(EQ|UQ|kQ|0:)[a-zA-Z0-9_-]{46,48}", addr):
        matches.extend(["TON", "USDT_TON"])
    if re.fullmatch(r"r[1-9A-HJ-NP-Za-km-z]{24,34}", addr):
        matches.append("XRP")
    if re.fullmatch(r"cosmos1[a-z0-9]{38}", addr):
        matches.append("ATOM")
    if re.fullmatch(r"inj1[a-z0-9]{38}", addr):
        matches.append("INJ")
    if re.fullmatch(r"celestia1[a-z0-9]{38}", addr):
        matches.append("TIA")
    return matches


@dataclass
class Settings:
    etherscan_api_key: str = os.getenv("ETHERSCAN_API_KEY", "")
    trongrid_api_key: str = os.getenv("TRONGRID_API_KEY", "")
    toncenter_api_key: str = os.getenv("TONCENTER_API_KEY", "")
    btc_api_url: str = os.getenv("BTC_API_URL", "https://blockstream.info/api")
    eth_rpc_url: str = os.getenv("ETH_RPC_URL", "https://ethereum-rpc.publicnode.com")
    bsc_rpc_url: str = os.getenv("BSC_RPC_URL", "https://bsc-rpc.publicnode.com")
    polygon_rpc_url: str = os.getenv("POLYGON_RPC_URL", "https://polygon-bor-rpc.publicnode.com")
    arb_rpc_url: str = os.getenv("ARB_RPC_URL", "https://arbitrum-one-rpc.publicnode.com")
    op_rpc_url: str = os.getenv("OP_RPC_URL", "https://optimism-rpc.publicnode.com")
    base_rpc_url: str = os.getenv("BASE_RPC_URL", "https://base-rpc.publicnode.com")
    avax_rpc_url: str = os.getenv("AVAX_RPC_URL", "https://avalanche-c-chain-rpc.publicnode.com")
    sol_rpc_url: str = os.getenv("SOL_RPC_URL", "https://api.mainnet-beta.solana.com")
    tron_api_url: str = os.getenv("TRON_API_URL", "https://api.trongrid.io")
    ton_api_url: str = os.getenv("TON_API_URL", "https://toncenter.com/api/v2")
    tg_bot_token: str = os.getenv("TG_BOT_TOKEN", "")
    tg_chat_id: str = os.getenv("TG_CHAT_ID", "")
    webhook_url: str = os.getenv("WEBHOOK_URL", "")
    cache_ttl: int = int(os.getenv("MACRYPTO_CACHE_TTL", "45"))


@dataclass
class TransferEvent:
    txid: str
    network: str
    symbol: str
    sender: str
    recipient: str
    amount: float
    timestamp: int
    memo: str | None = None
    block_or_slot: int | str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def dt_utc(self) -> str:
        return datetime.fromtimestamp(self.timestamp, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


@dataclass
class SearchHit:
    event: TransferEvent
    score: float
    reason: str


@dataclass
class SearchReport:
    hits: list[SearchHit]
    complete: bool
    warnings: list[str] = field(default_factory=list)
    scanned_items: int = 0
    memo_fallback_used: bool = False


@dataclass
class FlowEdge:
    depth: int
    direction: str
    sender: str
    recipient: str
    amount: float
    symbol: str
    network: str
    txid: str
    timestamp: int


class TagStore:
    def __init__(self, path: Path = TAGS_FILE) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._data: dict[str, str] = self._load()

    def _load(self) -> dict[str, str]:
        if not self.path.exists():
            return {}
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            return {k.lower(): str(v) for k, v in raw.items()} if isinstance(raw, dict) else {}
        except Exception:
            return {}

    def set_tag(self, address: str, label: str) -> None:
        self._data[address.strip().lower()] = label.strip()
        self.path.write_text(json.dumps(self._data, ensure_ascii=False, indent=2), encoding="utf-8")

    def get_tag(self, address: str) -> str | None:
        return self._data.get(address.strip().lower())

    def all_tags(self) -> dict[str, str]:
        return dict(self._data)


class TTLCache:
    def __init__(self, ttl_sec: int, cache_dir: Path = CACHE_DIR) -> None:
        self.ttl_sec = ttl_sec
        self.cache_dir = cache_dir
        self.cache_dir.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        h = hashlib.sha256(key.encode("utf-8")).hexdigest()
        return self.cache_dir / f"{h}.json"

    def get(self, key: str) -> Any | None:
        if self.ttl_sec <= 0:
            return None
        p = self._path(key)
        if not p.exists():
            return None
        try:
            obj = json.loads(p.read_text(encoding="utf-8"))
            if time.time() - float(obj.get("ts", 0)) <= self.ttl_sec:
                return obj.get("data")
        except Exception:
            return None
        return None

    def set(self, key: str, data: Any) -> None:
        if self.ttl_sec <= 0:
            return
        p = self._path(key)
        p.write_text(json.dumps({"ts": time.time(), "data": data}, ensure_ascii=False), encoding="utf-8")


class BlockchainClient:
    def __init__(self, settings: Settings, timeout: float = 20.0) -> None:
        self.settings = settings
        self.cache = TTLCache(settings.cache_ttl)
        self.http = httpx.AsyncClient(timeout=timeout, headers={"User-Agent": "macrypto/1.0"})

    async def close(self) -> None:
        await self.http.aclose()

    def _iso_to_ts(self, iso_str: str | None) -> int:
        if not iso_str:
            return int(time.time())
        try:
            return int(datetime.fromisoformat(iso_str.replace("Z", "+00:00")).timestamp())
        except ValueError:
            return int(time.time())

    def _evm_rpc(self, network: str) -> str:
        mapping = {
            "ethereum": self.settings.eth_rpc_url,
            "bsc": self.settings.bsc_rpc_url,
            "polygon": self.settings.polygon_rpc_url,
            "arbitrum": self.settings.arb_rpc_url,
            "optimism": self.settings.op_rpc_url,
            "base": self.settings.base_rpc_url,
            "avalanche": self.settings.avax_rpc_url,
        }
        return mapping.get(network, self.settings.eth_rpc_url)

    async def get_balance(self, asset: AssetSpec, address: str) -> float | None:
        ck = f"bal:{asset.code}:{address.lower()}"
        cached = self.cache.get(ck)
        if cached is not None:
            return float(cached)

        val: float | None = None
        if asset.code == "BTC":
            r = await self.http.get(f"{self.settings.btc_api_url}/address/{address}")
            r.raise_for_status()
            d = r.json()
            val = (int(d.get("chain_stats", {}).get("funded_txo_sum", 0)) - int(d.get("chain_stats", {}).get("spent_txo_sum", 0))) / (10 ** asset.decimals)
        elif asset.family == "evm" and asset.contract is None:
            r = await self.http.post(self._evm_rpc(asset.network), json={"jsonrpc": "2.0", "method": "eth_getBalance", "params": [address, "latest"], "id": 1})
            r.raise_for_status()
            val = int(r.json().get("result", "0x0"), 16) / (10 ** asset.decimals)
        elif asset.family == "evm" and asset.contract is not None and asset.network in BLOCKSCOUT_V2:
            r = await self.http.get(f"{BLOCKSCOUT_V2[asset.network]}/addresses/{address}/tokens")
            r.raise_for_status()
            val = 0.0
            for entry in r.json().get("items", []):
                if ((entry.get("token") or {}).get("address") or "").lower() == asset.contract.lower():
                    val = int(entry.get("value", "0")) / (10 ** asset.decimals)
                    break
        elif asset.family == "tron" and asset.contract is None:
            headers = {"TRON-PRO-API-KEY": self.settings.trongrid_api_key} if self.settings.trongrid_api_key else {}
            r = await self.http.get(f"{self.settings.tron_api_url}/v1/accounts/{address}", headers=headers)
            r.raise_for_status()
            items = r.json().get("data", [])
            val = (int(items[0].get("balance", 0)) / (10 ** asset.decimals)) if items else 0.0
        elif asset.family == "tron" and asset.contract is not None:
            headers = {"TRON-PRO-API-KEY": self.settings.trongrid_api_key} if self.settings.trongrid_api_key else {}
            r = await self.http.get(f"{self.settings.tron_api_url}/v1/accounts/{address}", headers=headers)
            r.raise_for_status()
            items = r.json().get("data", [])
            val = 0.0
            if items:
                for trc in items[0].get("trc20", []):
                    if asset.contract in trc:
                        val = int(trc[asset.contract]) / (10 ** asset.decimals)
                        break
        elif asset.family == "solana" and asset.contract is None:
            r = await self.http.post(self.settings.sol_rpc_url, json={"jsonrpc": "2.0", "method": "getBalance", "params": [address], "id": 1})
            r.raise_for_status()
            val = int((r.json().get("result") or {}).get("value", 0)) / (10 ** asset.decimals)
        elif asset.family == "ton" and asset.contract is None:
            headers = {"X-API-Key": self.settings.toncenter_api_key} if self.settings.toncenter_api_key else {}
            r = await self.http.get(f"{self.settings.ton_api_url}/getAddressBalance", params={"address": address}, headers=headers)
            r.raise_for_status()
            if r.json().get("ok"):
                val = int(r.json().get("result", "0")) / (10 ** asset.decimals)
        elif asset.family == "ripple":
            r = await self.http.post("https://xrplcluster.com/", json={"method": "account_info", "params": [{"account": address, "ledger_index": "validated"}]})
            r.raise_for_status()
            drops = ((r.json().get("result") or {}).get("account_data") or {}).get("Balance")
            val = int(drops) / (10 ** asset.decimals) if drops is not None else 0.0
        elif asset.family == "cosmos" and asset.network in COSMOS_REST:
            base_url, denom = COSMOS_REST[asset.network]
            r = await self.http.get(f"{base_url}/cosmos/bank/v1beta1/balances/{address}")
            r.raise_for_status()
            val = 0.0
            for b in r.json().get("balances", []):
                if b.get("denom") == denom:
                    val = int(b.get("amount", "0")) / (10 ** asset.decimals)
                    break

        if val is not None:
            self.cache.set(ck, val)
        return val

    async def fetch_address_transfers(self, asset: AssetSpec, address: str, limit: int = 30) -> list[TransferEvent]:
        ck = f"txs:{asset.code}:{address.lower()}:{limit}"
        cached = self.cache.get(ck)
        if cached is not None:
            return [TransferEvent(**item) for item in cached]

        events: list[TransferEvent] = []
        if asset.code == "BTC":
            r = await self.http.get(f"{self.settings.btc_api_url}/address/{address}/txs")
            r.raise_for_status()
            for tx in r.json()[:limit]:
                ts = int((tx.get("status") or {}).get("block_time") or time.time())
                vin_addrs = [(prev.get("prevout") or {}).get("scriptpubkey_address") or "" for prev in tx.get("vin", [])]
                sender = vin_addrs[0] if vin_addrs else "unknown"
                is_sender = address in vin_addrs
                for vout in tx.get("vout", []):
                    rcpt = vout.get("scriptpubkey_address") or ""
                    val = int(vout.get("value", 0)) / (10 ** asset.decimals)
                    if val <= 0 or not rcpt:
                        continue
                    if is_sender and rcpt != address:
                        events.append(TransferEvent(tx["txid"], asset.network, asset.symbol, address, rcpt, val, ts, block_or_slot=(tx.get("status") or {}).get("block_height")))
                    elif not is_sender and rcpt == address:
                        events.append(TransferEvent(tx["txid"], asset.network, asset.symbol, sender, address, val, ts, block_or_slot=(tx.get("status") or {}).get("block_height")))
        elif asset.family == "tron" and asset.contract is not None:
            headers = {"TRON-PRO-API-KEY": self.settings.trongrid_api_key} if self.settings.trongrid_api_key else {}
            r = await self.http.get(f"{self.settings.tron_api_url}/v1/accounts/{address}/transactions/trc20", params={"limit": limit, "contract_address": asset.contract, "only_confirmed": "true"}, headers=headers)
            r.raise_for_status()
            for row in r.json().get("data", []):
                events.append(TransferEvent(row.get("transaction_id", ""), asset.network, asset.symbol, row.get("from", ""), row.get("to", ""), int(row.get("value", "0")) / (10 ** asset.decimals), int(row.get("block_timestamp", 0)) // 1000))
        elif asset.family == "evm" and asset.network in BLOCKSCOUT_V2:
            api_base = BLOCKSCOUT_V2[asset.network]
            if asset.contract is not None:
                r = await self.http.get(f"{api_base}/addresses/{address}/token-transfers", params={"token": asset.contract})
                r.raise_for_status()
                for item in r.json().get("items", [])[:limit]:
                    total = item.get("total") or {}
                    dec = int(total.get("decimals") or asset.decimals)
                    val = int(total.get("value") or "0") / (10 ** dec)
                    if val > 0:
                        events.append(TransferEvent(item.get("tx_hash", ""), asset.network, asset.symbol, ((item.get("from") or {}).get("hash") or ""), ((item.get("to") or {}).get("hash") or ""), val, self._iso_to_ts(item.get("timestamp")), block_or_slot=item.get("block_number")))
            else:
                r = await self.http.get(f"{api_base}/addresses/{address}/transactions")
                r.raise_for_status()
                for item in r.json().get("items", [])[:limit]:
                    if item.get("status") != "ok":
                        continue
                    val = int(item.get("value", "0")) / (10 ** asset.decimals)
                    if val > 0:
                        events.append(TransferEvent(item.get("hash", ""), asset.network, asset.symbol, ((item.get("from") or {}).get("hash") or ""), ((item.get("to") or {}).get("hash") or ""), val, self._iso_to_ts(item.get("timestamp")), block_or_slot=item.get("block_number")))
        elif asset.family == "solana":
            sig_resp = await self.http.post(self.settings.sol_rpc_url, json={"jsonrpc": "2.0", "method": "getSignaturesForAddress", "params": [address, {"limit": limit}], "id": 1})
            sig_resp.raise_for_status()
for s_item in (sig_resp.json().get("result") or [])[:limit]:
                sig = s_item.get("signature")
                if not sig or s_item.get("err"):
                    continue
                tx_resp = await self.http.post(self.settings.sol_rpc_url, json={"jsonrpc": "2.0", "method": "getTransaction", "params": [sig, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}], "id": 1})
                tx_resp.raise_for_status()
                res = tx_resp.json().get("result") or {}
                ts = int(res.get("blockTime") or s_item.get("blockTime") or time.time())
                for ix in (((res.get("transaction") or {}).get("message") or {}).get("instructions") or []):
                    parsed = ix.get("parsed")
                    if isinstance(parsed, dict) and parsed.get("type") == "transfer":
                        info = parsed.get("info") or {}
                        lamports = info.get("lamports")
                        if lamports is not None and int(lamports) > 0:
                            events.append(TransferEvent(sig, asset.network, asset.symbol, info.get("source", ""), info.get("destination", ""), int(lamports) / (10 ** asset.decimals), ts, block_or_slot=res.get("slot")))
        elif asset.family == "ton":
            headers = {"X-API-Key": self.settings.toncenter_api_key} if self.settings.toncenter_api_key else {}
            r = await self.http.get(f"{self.settings.ton_api_url}/getTransactionsStd", params={"address": address, "limit": limit}, headers=headers)
            r.raise_for_status()
            if r.json().get("ok"):
                for tx in r.json().get("result", []):
                    ts = int(tx.get("now") or time.time())
                    tx_hash = (tx.get("transaction_id") or {}).get("hash") or tx.get("hash") or ""
                    for msg in tx.get("out_msgs", []):
                        val_nano = int(msg.get("value") or "0")
                        if val_nano > 0:
                            events.append(TransferEvent(tx_hash, asset.network, asset.symbol, msg.get("source") or address, msg.get("destination") or "", val_nano / (10 ** asset.decimals), ts, memo=msg.get("message") or None))
                    in_msg = tx.get("in_msg") or {}
                    in_val = int(in_msg.get("value") or "0")
                    if in_val > 0:
                        events.append(TransferEvent(tx_hash, asset.network, asset.symbol, in_msg.get("source") or "", in_msg.get("destination") or address, in_val / (10 ** asset.decimals), ts, memo=in_msg.get("message") or None))
        elif asset.family == "ripple":
            r = await self.http.post("https://xrplcluster.com/", json={"method": "account_tx", "params": [{"account": address, "limit": limit, "ledger_index_min": -1, "ledger_index_max": -1}]})
            r.raise_for_status()
            for entry in ((r.json().get("result") or {}).get("transactions") or []):
                tx = entry.get("tx_json") or entry.get("tx") or {}
                if tx.get("TransactionType") != "Payment":
                    continue
                amt = tx.get("DeliverMax") or tx.get("Amount")
                if not isinstance(amt, str):
                    continue
                ts_r = int(tx.get("date") or 0)
                events.append(TransferEvent(entry.get("hash") or "", asset.network, asset.symbol, tx.get("Account", ""), tx.get("Destination", ""), int(amt) / (10 ** asset.decimals), ts_r + 946684800 if ts_r else int(time.time()), memo=str(tx["DestinationTag"]) if tx.get("DestinationTag") is not None else None, block_or_slot=tx.get("ledger_index")))
        elif asset.family == "cosmos" and asset.network in COSMOS_REST:
            base_url, denom = COSMOS_REST[asset.network]
            r = await self.http.get(f"{base_url}/cosmos/tx/v1beta1/txs", params={"query": f"transfer.recipient='{address}'", "pagination.limit": limit})
            r.raise_for_status()
            for resp in (r.json().get("tx_responses") or [])[:limit]:
                tx_hash = resp.get("txhash", "")
                ts = self._iso_to_ts(resp.get("timestamp"))
                memo = ((resp.get("tx") or {}).get("body") or {}).get("memo") or None
                for ev_block in resp.get("events", []):
                    if ev_block.get("type") != "transfer":
                        continue
                    attrs = {a.get("key"): a.get("value") for a in ev_block.get("attributes", [])}
                    raw_amt = attrs.get("amount", "")
                    if raw_amt.endswith(denom) and raw_amt[: -len(denom)].isdigit():
                        events.append(TransferEvent(tx_hash, asset.network, asset.symbol, attrs.get("sender", ""), attrs.get("recipient", ""), int(raw_amt[: -len(denom)]) / (10 ** asset.decimals), ts, memo=memo, block_or_slot=resp.get("height")))

        self.cache.set(ck, [e.__dict__ for e in events])
        return events

    async def get_tx_by_hash(self, asset: AssetSpec, txid: str) -> dict[str, Any]:
        if asset.code == "BTC":
            r = await self.http.get(f"{self.settings.btc_api_url}/tx/{txid}")
            r.raise_for_status()
            return r.json()
        if asset.family == "evm":
            r = await self.http.post(self._evm_rpc(asset.network), json={"jsonrpc": "2.0", "method": "eth_getTransactionByHash", "params": [txid], "id": 1})
            r.raise_for_status()
            return r.json().get("result") or {}
        if asset.family == "tron":
            headers = {"TRON-PRO-API-KEY": self.settings.trongrid_api_key} if self.settings.trongrid_api_key else {}
            r = await self.http.post(f"{self.settings.tron_api_url}/wallet/gettransactionbyid", json={"value": txid}, headers=headers)
            r.raise_for_status()
            return r.json()
        if asset.family == "solana":
            r = await self.http.post(self.settings.sol_rpc_url, json={"jsonrpc": "2.0", "method": "getTransaction", "params": [txid, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}], "id": 1})
            r.raise_for_status()
            return r.json().get("result") or {}
        if asset.family == "ripple":
            r = await self.http.post("https://xrplcluster.com/", json={"method": "tx", "params": [{"transaction": txid, "binary": False}]})
            r.raise_for_status()
            return r.json().get("result") or {}
        if asset.family == "cosmos" and asset.network in COSMOS_REST:
            base_url, _ = COSMOS_REST[asset.network]
            r = await self.http.get(f"{base_url}/cosmos/tx/v1beta1/txs/{txid}")
            r.raise_for_status()
            return r.json().get("tx_response") or {}
        raise ValueError(f"Прямой поиск по хешу для '{asset.network}' не подключён")


def parse_utc_dt(date_str: str, time_str: str | None = None) -> int:
    clean_time = (time_str or "00:00:00").strip()
    if len(clean_time) == 5:
        clean_time = f"{clean_time}:00"
    dt = datetime.strptime(f"{date_str.strip()} {clean_time}", "%d.%m.%Y %H:%M:%S").replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def score_candidate(ev: TransferEvent, start_ts: int | None, end_ts: int | None, amount_min: float | None, amount_max: float | None, tolerance: float, memo: str | None) -> SearchHit | None:
    score = 0.0
    reasons: list[str] = []
    has_time = start_ts is not None and end_ts is not None
    has_amount = amount_min is not None and amount_max is not None
    has_memo = bool(memo and memo.strip())

    if has_time and has_amount:
        w_time, w_amt, w_memo = (0.45, 0.45, 0.10) if has_memo else (0.50, 0.50, 0.0)
    elif has_time:
        w_time, w_amt, w_memo = (0.90, 0.0, 0.10) if has_memo else (1.00, 0.0, 0.0)
    elif has_amount:
        w_time, w_amt, w_memo = (0.0, 0.90, 0.10) if has_memo else (0.0, 1.00, 0.0)
    else:
        w_time, w_amt, w_memo = (0.0, 0.0, 1.0) if has_memo else (0.0, 0.0, 0.0)

    if has_time:
        assert start_ts is not None and end_ts is not None
        if ev.timestamp < start_ts or ev.timestamp > end_ts:
            return None
        mid_ts = (start_ts + end_ts) / 2.0
        half_span = max((end_ts - start_ts) / 2.0, 1.0)
        score += max(0.0, 1.0 - (abs(ev.timestamp - mid_ts) / half_span)) * w_time
        reasons.append("time")

    if has_amount:
        assert amount_min is not None and amount_max is not None
        if ev.amount < amount_min * (1.0 - tolerance) or ev.amount > amount_max * (1.0 + tolerance):
            return None
        if amount_min <= ev.amount <= amount_max:
            amt_ratio = 1.0
        else:
            mid = (amount_min + amount_max) / 2.0
            diff = min(abs(ev.amount - mid), abs(ev.amount - amount_min), abs(ev.amount - amount_max))
            amt_ratio = max(0.0, 1.0 - (diff / max(mid * max(tolerance, 1e-6), 1e-9)))
        score += amt_ratio * w_amt
        reasons.append(f"amt={ev.amount:g}")

    if has_memo:
        assert memo is not None
        if memo.strip().lower() not in (ev.memo or "").lower():
            return None
        score += w_memo
        reasons.append("memo")

    if not has_time and not has_amount and not has_memo:
        score = 1.0
        reasons.append("all")

    return SearchHit(event=ev, score=round(score * 100, 1), reason=", ".join(reasons))


async def search_transactions(client: BlockchainClient, asset: AssetSpec, address: str | None = None, start_ts: int | None = None, end_ts: int | None = None, amount_min: float | None = None, amount_max: float | None = None, tolerance: float = 0.01, memo: str | None = None, limit: int = 100, memo_fallback: bool = True) -> SearchReport:
    warnings: list[str] = []
    complete = True
    if address:
        raw_events = await client.fetch_address_transfers(asset, address, limit=limit)
    elif asset.code == "BTC":
        warnings.append("BTC-поиск без адреса проверяет последние блоки с tip")
        complete = False
        tip_resp = await client.http.get(f"{client.settings.btc_api_url}/blocks/tip/height")
        tip_resp.raise_for_status()
        tip_h = int(tip_resp.text.strip())
        raw_events = []
        for h in range(max(0, tip_h - 3), tip_h + 1):
            bh = (await client.http.get(f"{client.settings.btc_api_url}/block-height/{h}")).text.strip()
            for tx in (await client.http.get(f"{client.settings.btc_api_url}/block/{bh}/txs")).json():
                ts = int((tx.get("status") or {}).get("block_time") or time.time())
                sender = ((tx.get("vin") or [{}])[0].get("prevout") or {}).get("scriptpubkey_address") or "coinbase"
                for vout in tx.get("vout", []):
                    rcpt = vout.get("scriptpubkey_address") or ""
                    val = int(vout.get("value", 0)) / (10 ** asset.decimals)
                    if rcpt and val > 0:
                        raw_events.append(TransferEvent(tx.get("txid", ""), asset.network, asset.symbol, sender, rcpt, val, ts, block_or_slot=h))
    elif asset.family == "tron" and asset.contract is not None:
        headers = {"TRON-PRO-API-KEY": client.settings.trongrid_api_key} if client.settings.trongrid_api_key else {}
        params: dict[str, Any] = {"limit": min(limit, 200), "contract_address": asset.contract, "only_confirmed": "true"}
        if start_ts is not None:
            params["min_block_timestamp"] = start_ts * 1000
        if end_ts is not None:
            params["max_block_timestamp"] = end_ts * 1000
        rows = (await client.http.get(f"{client.settings.tron_api_url}/v1/transactions", params=params, headers=headers)).json().get("data") or []
        if len(rows) >= min(limit, 200):
            complete = False
            warnings.append("Достигнут лимит записей TronGrid для окна")
        raw_events = [TransferEvent(r.get("transaction_id", ""), asset.network, asset.symbol, r.get("from", ""), r.get("to", ""), int(r.get("value", "0")) / (10 ** asset.decimals), int(r.get("block_timestamp", 0)) // 1000) for r in rows]
    elif asset.family == "evm" and asset.network in BLOCKSCOUT_V2:
        warnings.append("EVM-поиск без адреса читает последние записи Blockscout v2")
        complete = False
        api_base = BLOCKSCOUT_V2[asset.network]
        items = (await client.http.get(f"{api_base}/token-transfers" if asset.contract else f"{api_base}/transactions", params={"token": asset.contract} if asset.contract else None)).json().get("items") or []
        raw_events = []
        for item in items[:limit]:
            if asset.contract:
                t = item.get("total") or {}
                val = int(t.get("value") or "0") / (10 ** int(t.get("decimals") or asset.decimals))
                if val > 0:
                    raw_events.append(TransferEvent(item.get("tx_hash", ""), asset.network, asset.symbol, ((item.get("from") or {}).get("hash") or ""), ((item.get("to") or {}).get("hash") or ""), val, client._iso_to_ts(item.get("timestamp")), block_or_slot=item.get("block_number")))
            elif item.get("status") == "ok":
                val = int(item.get("value") or "0") / (10 ** asset.decimals)
                if val > 0:
                    raw_events.append(TransferEvent(item.get("hash", ""), asset.network, asset.symbol, ((item.get("from") or {}).get("hash") or ""), ((item.get("to") or {}).get("hash") or ""), val, client._iso_to_ts(item.get("timestamp")), block_or_slot=item.get("block_number")))
    else:
        return SearchReport([], False, [f"Поиск без адреса для '{asset.network}' требует --address или --txid"], 0, False)

    hits = [h for ev in raw_events if (h := score_candidate(ev, start_ts, end_ts, amount_min, amount_max, tolerance, memo))]
    used_fallback = False
    if not hits and memo and memo_fallback:
        used_fallback = True
        warnings.append(f"По memo '{memo}' совпадений нет — выполнен повтор без memo")
        hits = [h for ev in raw_events if (h := score_candidate(ev, start_ts, end_ts, amount_min, amount_max, tolerance, None))]
    hits.sort(key=lambda x: x.score, reverse=True)
    return SearchReport(hits, complete, warnings, len(raw_events), used_fallback)


async def trace_flows(client: BlockchainClient, asset: AssetSpec, start_address: str, direction: str = "out", max_depth: int = 3, min_amount: float = 0.0, per_address_limit: int = 25) -> list[FlowEdge]:
    mode = direction.lower().strip()
    if mode not in {"out", "in"}:
        raise ValueError("Направление должно быть 'out' или 'in'")
    edges: list[FlowEdge] = []
    visited: set[tuple[str, int]] = set()
    queue: deque[tuple[str, int]] = deque([(start_address.strip(), 1)])
    while queue:
        addr, depth = queue.popleft()
        key = (addr.lower(), depth)
        if depth > max_depth or key in visited:
            continue
        visited.add(key)
        for ev in await client.fetch_address_transfers(asset, addr, limit=per_address_limit):
            if ev.amount < min_amount:
                continue
            if mode == "out":
                if ev.sender.lower() != addr.lower() or not ev.recipient:
                    continue
                nxt = ev.recipient
            else:
                if ev.recipient.lower() != addr.lower() or not ev.sender:
                    continue
                nxt = ev.sender
            edges.append(FlowEdge(depth, mode, ev.sender, ev.recipient, ev.amount, ev.symbol, ev.network, ev.txid, ev.timestamp))
            if depth < max_depth:
                queue.append((nxt, depth + 1))
    return edges


def analyze_profile(address: str, events: list[TransferEvent]) -> dict[str, Any]:
    addr_l = address.lower()
    in_evs = [e for e in events if e.recipient.lower() == addr_l]
    out_evs = [e for e in events if e.sender.lower() == addr_l]
    in_sum = sum(e.amount for e in in_evs)
    out_sum = sum(e.amount for e in out_evs)
    ts_list = sorted(e.timestamp for e in events if e.timestamp > 0)
    hours = Counter(datetime.fromtimestamp(t, tz=timezone.utc).hour for t in ts_list)
    peak_hours = [f"{h:02d}:00 ({c})" for h, c in hours.most_common(3)]

    role = "Смешанная активность"
    if len(out_evs) >= 3 and in_sum > 0 and (out_sum / in_sum) >= 0.8:
        role = "Транзитный / прокладка"
    elif len(in_evs) > len(out_evs) * 2 and in_sum > out_sum:
        role = "Накопительный"
    elif len({e.sender.lower() for e in in_evs if e.sender}) >= 5 and len(out_evs) <= 2:
        role = "Сбор / депозитный узел"

    return {
        "first_seen": datetime.fromtimestamp(ts_list[0], tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC") if ts_list else "-",
        "last_seen": datetime.fromtimestamp(ts_list[-1], tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC") if ts_list else "-",
        "in_count": len(in_evs),
        "out_count": len(out_evs),
        "in_sum": in_sum,
        "out_sum": out_sum,
        "peak_hours_utc": ", ".join(peak_hours) if peak_hours else "-",
        "role": role,
    }


def export_edges(edges: list[FlowEdge], out_json: str | None, out_csv: str | None, out_dot: str | None) -> None:
    if out_json:
        Path(out_json).write_text(json.dumps([e.__dict__ for e in edges], ensure_ascii=False, indent=2), encoding="utf-8")
    if out_csv:
        with Path(out_csv).open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["depth", "direction", "sender", "recipient", "amount", "symbol", "network", "txid", "timestamp"])
            w.writeheader()
            for e in edges:
                w.writerow(e.__dict__)
    if out_dot:
        lines = ["digraph macrypto {", "  rankdir=LR;", '  node [shape=box, style="rounded,filled", fillcolor="#f4f6f8"];']
        for e in edges:
            s = e.sender.replace('"', '\\"')
            d = e.recipient.replace('"', '\\"')
            lines.append(f'  "{s}" -> "{d}" [label="{e.amount:g} {e.symbol} (h{e.depth})"];')
        lines.append("}")
        Path(out_dot).write_text("\n".join(lines) + "\n", encoding="utf-8")


async def send_alert(settings: Settings, text: str) -> None:
    async with httpx.AsyncClient(timeout=10.0) as http:
        if settings.tg_bot_token and settings.tg_chat_id:
            await http.post(f"https://api.telegram.org/bot{settings.tg_bot_token}/sendMessage", json={"chat_id": settings.tg_chat_id, "text": text})
        if settings.webhook_url:
            await http.post(settings.webhook_url, json={"alert": text})


async def watch_address(client: BlockchainClient, settings: Settings, asset: AssetSpec, address: str, interval_sec: int = 15) -> None:
    seen = {ev.txid for ev in await client.fetch_address_transfers(asset, address, limit=20) if ev.txid}
    console.print(f"[bold green]Мониторинг:[/] {asset.code} | {address} (каждые {interval_sec}с)")
    while True:
        await asyncio.sleep(interval_sec)
        for ev in await client.fetch_address_transfers(asset, address, limit=20):
            if ev.txid and ev.txid not in seen:
                seen.add(ev.txid)
                direction = "OUT ->" if ev.sender.lower() == address.lower() else "IN  <-"
                msg = f"[macrypto:{asset.code}] {direction} {ev.amount:g} {ev.symbol} | {ev.sender} -> {ev.recipient} | {ev.txid}"
                console.print(f"[bold magenta]{msg}[/]")
                await send_alert(settings, msg)


def _fmt_addr(addr: str, tags: TagStore) -> str:
    tag = tags.get_tag(addr)
    return f"{addr} [{tag}]" if tag else addr


async def run_cli(args: argparse.Namespace) -> int:
    settings = Settings()
    tags = TagStore()

    if args.command == "assets":
        t = Table(title=f"Активы и сети macrypto ({len(ASSETS)})")
        t.add_column("Код", style="cyan bold")
        t.add_column("Тикер")
        t.add_column("Сеть")
        t.add_column("Тип")
        for c in sorted(ASSETS):
            s = ASSETS[c]
            t.add_row(s.code, s.symbol, s.network, s.family)
        console.print(t)
        return 0

    if args.command == "detect":
        cands = detect_network_candidates(args.address)
        console.print(f"Адрес: [bold]{args.address}[/]")
        console.print("Подходящие коды активов:", ", ".join(cands) if cands else "не определено по формату")
        return 0
if args.command == "tags":
        t = Table(title="Сохранённые теги адресов")
        t.add_column("Адрес")
        t.add_column("Тег", style="cyan")
        for addr, lbl in tags.all_tags().items():
            t.add_row(addr, lbl)
        console.print(t)
        return 0

    client = BlockchainClient(settings)
    try:
        if args.command == "addr":
            asset = get_asset(args.asset)
            bal = await client.get_balance(asset, args.address)
            txs = await client.fetch_address_transfers(asset, args.address, limit=args.limit)
            prof = analyze_profile(args.address, txs)
            console.print(f"[bold green]{asset.code}[/] ({asset.network}) | {_fmt_addr(args.address, tags)}")
            if bal is not None:
                console.print(f"[bold cyan]Баланс:[/] {bal:g} {asset.symbol}")
            console.print(
                f"[bold]Профиль:[/] {prof['role']} | Первая: {prof['first_seen']} | Последняя: {prof['last_seen']} | "
                f"IN: {prof['in_count']} ({prof['in_sum']:g}) | OUT: {prof['out_count']} ({prof['out_sum']:g}) | Пики UTC: {prof['peak_hours_utc']}"
            )
            t = Table(title=f"Переводы ({len(txs)})")
            t.add_column("Время (UTC)")
            t.add_column("Напр.")
            t.add_column("Сумма", justify="right")
            t.add_column("Контрагент")
            t.add_column("TXID")
            for ev in txs:
                is_out = ev.sender.lower() == args.address.lower()
                cp = ev.recipient if is_out else ev.sender
                t.add_row(ev.dt_utc, "[red]OUT[/]" if is_out else "[green]IN[/]", f"{ev.amount:g} {ev.symbol}", _fmt_addr(cp, tags), ev.txid)
            console.print(t)
            return 0

        if args.command == "find":
            asset = get_asset(args.asset)
            if args.txid:
                console.print_json(data=await client.get_tx_by_hash(asset, args.txid))
                return 0
            start_ts = end_ts = None
            if args.date:
                if "-" in args.date:
                    d1, d2 = args.date.split("-", 1)
                    start_ts, end_ts = parse_utc_dt(d1, "00:00:00"), parse_utc_dt(d2, "23:59:59")
                else:
                    c = parse_utc_dt(args.date, args.time)
                    start_ts, end_ts = c - args.window, c + args.window
            amt_min = amt_max = None
            if args.amount:
                if "-" in args.amount and not args.amount.startswith("-"):
                    a1, a2 = args.amount.split("-", 1)
                    amt_min, amt_max = float(a1), float(a2)
                else:
                    amt_min = amt_max = float(args.amount)
            rep = await search_transactions(client, asset, args.address, start_ts, end_ts, amt_min, amt_max, args.tolerance, args.memo, args.limit, not args.no_memo_fallback)
            for w in rep.warnings:
                console.print(f"[yellow]Внимание:[/] {w}")
            t = Table(title=f"Найдено: {len(rep.hits)} (проверено: {rep.scanned_items})")
            t.add_column("Score", justify="right", style="bold yellow")
            t.add_column("Сумма", justify="right")
            t.add_column("Время (UTC)")
            t.add_column("Откуда -> Куда")
            t.add_column("Memo")
            t.add_column("TXID")
            for h in rep.hits:
                e = h.event
                t.add_row(f"{h.score}%", f"{e.amount:g} {e.symbol}", e.dt_utc, f"{_fmt_addr(e.sender, tags)} -> {_fmt_addr(e.recipient, tags)}", e.memo or "-", e.txid)
            console.print(t)
            if args.json:
                print(json.dumps({"complete": rep.complete, "warnings": rep.warnings, "hits": [{"score": h.score, "reason": h.reason, "event": h.event.__dict__} for h in rep.hits]}, ensure_ascii=False, indent=2))
            return 0 if rep.complete else 2

        if args.command == "trace":
            asset = get_asset(args.asset)
            edges = await trace_flows(client, asset, args.address, args.direction, args.depth, args.min_amount, args.limit)
            t = Table(title=f"Трассировка ({args.direction.upper()}): {len(edges)} связей")
            t.add_column("Хоп", justify="center")
            t.add_column("Откуда")
            t.add_column("Куда")
            t.add_column("Сумма", justify="right")
            t.add_column("TXID")
            for e in edges:
                t.add_row(str(e.depth), _fmt_addr(e.sender, tags), _fmt_addr(e.recipient, tags), f"{e.amount:g} {e.symbol}", e.txid)
            console.print(t)
            export_edges(edges, args.out_json, args.out_csv, args.out_dot)
            if args.json:
                print(json.dumps([e.__dict__ for e in edges], ensure_ascii=False, indent=2))
            return 0

        if args.command == "peers":
            asset = get_asset(args.asset)
            evs1 = await client.fetch_address_transfers(asset, args.address, limit=args.limit)
            cnt: Counter[str] = Counter()
            for e in evs1:
                if e.sender.lower() == args.address.lower() and e.recipient:
                    cnt[e.recipient.lower()] += 1
                elif e.recipient.lower() == args.address.lower() and e.sender:
                    cnt[e.sender.lower()] += 1
            t = Table(title=f"Топ контрагентов для {args.address}")
            t.add_column("Адрес")
            t.add_column("Связей", justify="right")
            for cp, c in cnt.most_common(15):
                t.add_row(_fmt_addr(cp, tags), str(c))
            console.print(t)
            if args.other:
                evs2 = await client.fetch_address_transfers(asset, args.other, limit=args.limit)
                p1 = {e.recipient.lower() if e.sender.lower() == args.address.lower() else e.sender.lower() for e in evs1}
                p2 = {e.recipient.lower() if e.sender.lower() == args.other.lower() else e.sender.lower() for e in evs2}
                common = sorted((p1 & p2) - {""})
                console.print(f"[bold cyan]Общих контрагентов ({len(common)}):[/] " + (", ".join(_fmt_addr(x, tags) for x in common) if common else "нет"))
            return 0

        if args.command == "watch":
            await watch_address(client, settings, get_asset(args.asset), args.address, args.interval)
            return 0
    finally:
        await client.close()

    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="macrypto", description="macrypto — единый CLI-инструмент OSINT, поиска, трассировки и мониторинга (46 активов)")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("assets", help="Список поддерживаемых активов")

    p_det = sub.add_parser("detect", help="Определить возможные сети по формату адреса")
    p_det.add_argument("address")

    p_tag = sub.add_parser("tag", help="Назначить или прочитать локальный тег адреса")
    p_tag.add_argument("address")
    p_tag.add_argument("label", nargs="?")

    sub.add_parser("tags", help="Показать все локальные теги")

    p_addr = sub.add_parser("addr", help="Баланс, поведенческий профиль и переводы адреса")
    p_addr.add_argument("-a", "--asset", required=True)
    p_addr.add_argument("address")
    p_addr.add_argument("--limit", type=int, default=30)

    p_find = sub.add_parser("find", help="Поиск по TXID или по времени/сумме/memo")
    p_find.add_argument("-a", "--asset", required=True)
    p_find.add_argument("--txid")
    p_find.add_argument("--address")
    p_find.add_argument("--date", help="ДД.ММ.ГГГГ или ДД.ММ.ГГГГ-ДД.ММ.ГГГГ (UTC)")
    p_find.add_argument("--time", help="ЧЧ:ММ или ЧЧ:ММ:СС (UTC)")
    p_find.add_argument("--window", type=int, default=300)
    p_find.add_argument("--amount", help="Число или диапазон min-max")
    p_find.add_argument("--tolerance", type=float, default=0.01)
    p_find.add_argument("--memo")
    p_find.add_argument("--no-memo-fallback", action="store_true")
    p_find.add_argument("--limit", type=int, default=100)
    p_find.add_argument("--json", action="store_true")

    p_tr = sub.add_parser("trace", help="Трассировка цепочки переводов")
    p_tr.add_argument("-a", "--asset", required=True)
    p_tr.add_argument("address")
    p_tr.add_argument("--direction", choices=["out", "in"], default="out")
    p_tr.add_argument("--depth", type=int, default=3)
    p_tr.add_argument("--min-amount", type=float, default=0.0)
    p_tr.add_argument("--limit", type=int, default=25)
    p_tr.add_argument("--out-json")
    p_tr.add_argument("--out-csv")
    p_tr.add_argument("--out-dot")
    p_tr.add_argument("--json", action="store_true")

    p_pe = sub.add_parser("peers", help="Топ контрагентов и пересечение двух адресов")
    p_pe.add_argument("-a", "--asset", required=True)
    p_pe.add_argument("address")
    p_pe.add_argument("--other")
    p_pe.add_argument("--limit", type=int, default=50)

    p_wa = sub.add_parser("watch", help="Мониторинг адреса в реальном времени")
    p_wa.add_argument("-a", "--asset", required=True)
    p_wa.add_argument("address")
    p_wa.add_argument("--interval", type=int, default=15)

    return p


def main() -> None:
    raise SystemExit(asyncio.run(run_cli(build_parser().parse_args())))


if __name__ == "__main__":
    main()
