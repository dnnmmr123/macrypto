#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
from collections import defaultdict, deque
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

from rich.console import Console
from rich.table import Table

from macrypto import (
    STATE_DIR,
    BlockchainClient,
    FlowEdge,
    Settings,
    TagStore,
    TransferEvent,
    _fmt_addr,
    get_asset,
    trace_flows,
)

console = Console()
RUNS_DIR = STATE_DIR / "runs"


def deduplicate_events(events: list[TransferEvent]) -> list[TransferEvent]:
    """Оставляет наиболее значимую запись на каждый TXID (удобно для UTXO и мультивыходных tx)."""
    best_by_tx: dict[str, TransferEvent] = {}
    for ev in events:
        key = ev.txid or f"{ev.timestamp}:{ev.sender}:{ev.recipient}:{ev.amount}"
        prev = best_by_tx.get(key)
        if prev is None or ev.amount > prev.amount:
            best_by_tx[key] = ev
    return list(best_by_tx.values())


def find_common_funders(
    events_by_addr: dict[str, list[TransferEvent]],
    min_amount: float = 0.0,
) -> list[dict[str, Any]]:
    """Находит отправителей, которые переводили средства сразу нескольким целевым адресам."""
    sources_map: dict[str, set[str]] = defaultdict(set)
    totals_map: dict[str, float] = defaultdict(float)
    tx_count_map: dict[str, int] = defaultdict(int)

    for target_addr, evs in events_by_addr.items():
        t_low = target_addr.lower()
        for ev in deduplicate_events(evs):
            if ev.recipient.lower() == t_low and ev.sender and ev.amount >= min_amount:
                src_low = ev.sender.lower()
                sources_map[src_low].add(t_low)
                totals_map[src_low] += ev.amount
                tx_count_map[src_low] += 1

    ranked: list[dict[str, Any]] = []
    for src, targets in sources_map.items():
        if len(targets) >= 2:
            ranked.append(
                {
                    "funder": src,
                    "funded_targets_count": len(targets),
                    "funded_targets": sorted(targets),
                    "total_amount": round(totals_map[src], 8),
                    "tx_count": tx_count_map[src],
                }
            )
    ranked.sort(key=lambda item: (item["funded_targets_count"], item["total_amount"]), reverse=True)
    return ranked


def detect_fanout(
    events: list[TransferEvent],
    source_address: str,
    window_sec: int = 3600,
    min_recipients: int = 3,
    min_amount: float = 0.0,
) -> list[dict[str, Any]]:
    """Ищет окна веерных исходящих переводов с одного адреса на несколько получателей."""
    src_low = source_address.lower()
    outs = [
        ev
        for ev in deduplicate_events(events)
        if ev.sender.lower() == src_low and ev.recipient and ev.amount >= min_amount
    ]
    outs.sort(key=lambda e: e.timestamp)

    clusters: list[dict[str, Any]] = []
    n = len(outs)
    for i in range(n):
        window_evs = [outs[i]]
        for j in range(i + 1, n):
            if outs[j].timestamp - outs[i].timestamp <= window_sec:
                window_evs.append(outs[j])
            else:
                break
        unique_rcpts = {e.recipient.lower() for e in window_evs}
        if len(unique_rcpts) >= min_recipients:
            clusters.append(
                {
                    "start_utc": window_evs[0].dt_utc,
                    "end_utc": window_evs[-1].dt_utc,
                    "tx_count": len(window_evs),
                    "unique_recipients": len(unique_rcpts),
                    "total_amount": round(sum(e.amount for e in window_evs), 8),
                    "recipients": sorted(unique_rcpts),
                }
            )
    return clusters


async def find_bridge_paths(
    client: BlockchainClient,
    asset: Any,
    addr_a: str,
    addr_b: str,
    max_depth: int = 4,
    min_amount: float = 0.0,
    per_address_limit: int = 30,
    max_paths: int = 20,
) -> list[list[dict[str, Any]]]:
    """Ищет хронологические цепочки переводов от addr_a к addr_b за <= max_depth хопов."""
    start_low = addr_a.strip().lower()
    goal_low = addr_b.strip().lower()
    if not start_low or not goal_low or start_low == goal_low:
        return []

    adj_cache: dict[str, list[TransferEvent]] = {}
    paths: list[list[dict[str, Any]]] = []
    queue: deque[tuple[str, list[dict[str, Any]], set[str], int | None]] = deque(
        [(start_low, [], {start_low}, None)]
    )

    while queue and len(paths) < max_paths:
        curr, chain, seen_in_path, last_ts = queue.popleft()
        if len(chain) >= max_depth:
            continue

        if curr not in adj_cache:
            evs = await client.fetch_address_transfers(asset, curr, limit=per_address_limit)
            adj_cache[curr] = deduplicate_events(evs)

        for ev in adj_cache[curr]:
            if ev.sender.lower() != curr or not ev.recipient:
                continue
            if ev.amount < min_amount:
                continue
            if last_ts is not None and ev.timestamp < last_ts:
                continue

            nxt = ev.recipient.lower()
            if nxt in seen_in_path:
                continue

            step = {
                "hop": len(chain) + 1,
                "sender": ev.sender,
                "recipient": ev.recipient,
                "amount": ev.amount,
                "symbol": ev.symbol,
                "txid": ev.txid,
                "timestamp": ev.timestamp,
                "dt_utc": ev.dt_utc,
            }
            next_chain = chain + [step]
            if nxt == goal_low:
                paths.append(next_chain)
                if len(paths) >= max_paths:
                    break
            elif len(next_chain) < max_depth:
                queue.append((nxt, next_chain, seen_in_path | {nxt}, ev.timestamp))

    return paths


def find_time_links(
    events_a: list[TransferEvent],
    events_b: list[TransferEvent],
    addr_a: str,
    addr_b: str,
    max_gap_sec: int = 300,
    min_amount: float = 0.0,
    amount_tolerance: float = 0.15,
) -> list[dict[str, Any]]:
    """
    Находит пары операций между addr_a и addr_b, произошедшие в пределах max_gap_sec секунд,
    с опциональной проверкой близости сумм (доля amount_tolerance от большей суммы).
    """
    low_a = addr_a.strip().lower()
    low_b = addr_b.strip().lower()

    evs_a = [
        ev
        for ev in deduplicate_events(events_a)
        if ev.amount >= min_amount and ev.timestamp > 0
    ]
    evs_b = [
        ev
        for ev in deduplicate_events(events_b)
        if ev.amount >= min_amount and ev.timestamp > 0
    ]
    evs_a.sort(key=lambda e: e.timestamp)
    evs_b.sort(key=lambda e: e.timestamp)

    links: list[dict[str, Any]] = []
    for ea in evs_a:
        dir_a = "OUT" if ea.sender.lower() == low_a else ("IN" if ea.recipient.lower() == low_a else "REL")
        for eb in evs_b:
            gap = abs(eb.timestamp - ea.timestamp)
            if gap > max_gap_sec:
                continue

            max_amt = max(ea.amount, eb.amount)
            amt_diff = abs(ea.amount - eb.amount)
            rel_diff = (amt_diff / max_amt) if max_amt > 0 else 0.0
            if amount_tolerance >= 0 and rel_diff > amount_tolerance:
                continue

            dir_b = "OUT" if eb.sender.lower() == low_b else ("IN" if eb.recipient.lower() == low_b else "REL")
            links.append(
                {
                    "gap_sec": gap,
                    "dt_a_utc": ea.dt_utc,
                    "dir_a": dir_a,
                    "amount_a": ea.amount,
                    "txid_a": ea.txid,
                    "dt_b_utc": eb.dt_utc,
                    "dir_b": dir_b,
                    "amount_b": eb.amount,
                    "txid_b": eb.txid,
                    "symbol": ea.symbol or eb.symbol,
                    "amount_diff_pct": round(rel_diff * 100, 2),
                }
            )

    links.sort(key=lambda item: (item["gap_sec"], item["amount_diff_pct"]))
    return links


async def _safe_current_balance(client: Any, asset: Any, address: str) -> float | None:
    """Безопасно получает текущий баланс адреса, если метод есть в BlockchainClient."""
    if not address:
        return None
    for method_name in ("fetch_balance", "get_balance", "address_balance"):
        fn = getattr(client, method_name, None)
        if callable(fn):
            try:
                res = await fn(asset, address) if asyncio.iscoroutinefunction(fn) else fn(asset, address)
                if isinstance(res, (int, float)):
                    return float(res)
                if isinstance(res, dict) and "balance" in res:
                    return float(res["balance"])
            except Exception:
                return None
    return None


def _reconstruct_around_tx(
    events: list[TransferEvent],
    address: str,
    tx_ts: int,
    current_balance: float | None,
) -> dict[str, float | None]:
    """
    Оценивает баланс до и после транзакции по загруженной истории переводов.
    Если известен текущий баланс, откатывает переводы, произошедшие позже tx_ts.
    """
    addr_low = address.lower()
    later_events = [ev for ev in deduplicate_events(events) if ev.timestamp > tx_ts]
    net_after = 0.0
    for ev in later_events:
        if ev.recipient.lower() == addr_low:
            net_after += ev.amount
        if ev.sender.lower() == addr_low:
            net_after -= ev.amount

    if current_balance is None:
        return {"current": None, "after_tx": None, "before_tx": None}

    after_tx = round(current_balance - net_after, 8)
    tx_events = [
        ev
        for ev in deduplicate_events(events)
        if ev.timestamp == tx_ts and (ev.sender.lower() == addr_low or ev.recipient.lower() == addr_low)
    ]
    net_at_tx = 0.0
    for ev in tx_events:
        if ev.recipient.lower() == addr_low:
            net_at_tx += ev.amount
        if ev.sender.lower() == addr_low:
            net_at_tx -= ev.amount

    before_tx = round(after_tx - net_at_tx, 8)
    return {"current": current_balance, "after_tx": after_tx, "before_tx": before_tx}


def _calc_delta(before_tx: float | None, after_tx: float | None) -> float | None:
    """Считает изменение баланса (после TX минус до TX)."""
    if before_tx is None or after_tx is None:
        return None
    return round(after_tx - before_tx, 8)


def _fmt_delta(delta: float | None, symbol: str) -> str:
    if delta is None:
        return "—"
    sign = "+" if delta > 0 else ""
    return f"{sign}{delta:g} {symbol}"


async def inspect_tx_balances(
    client: BlockchainClient,
    asset: Any,
    txid: str | None = None,
    seed_address: str | None = None,
    sender: str | None = None,
    recipient: str | None = None,
    limit: int = 100,
) -> dict[str, Any]:
    """Собирает данные по транзакции и балансам отправителя и получателя."""
    target_ev: TransferEvent | None = None

    lookup_addrs = [a for a in (seed_address, sender, recipient) if a]
    for addr in lookup_addrs:
        evs = await client.fetch_address_transfers(asset, addr, limit=limit)
        if txid:
            for ev in evs:
                if ev.txid and ev.txid.lower() == txid.strip().lower():
                    target_ev = ev
                    break
        if target_ev:
            break

    src_addr = (sender or (target_ev.sender if target_ev else "") or "").strip()
    dst_addr = (recipient or (target_ev.recipient if target_ev else "") or "").strip()
    tx_ts = target_ev.timestamp if target_ev else 0

    src_evs = await client.fetch_address_transfers(asset, src_addr, limit=limit) if src_addr else []
    dst_evs = await client.fetch_address_transfers(asset, dst_addr, limit=limit) if dst_addr else []

    src_cur = await _safe_current_balance(client, asset, src_addr)
    dst_cur = await _safe_current_balance(client, asset, dst_addr)

    src_est = _reconstruct_around_tx(src_evs, src_addr, tx_ts, src_cur) if src_addr else {}
    dst_est = _reconstruct_around_tx(dst_evs, dst_addr, tx_ts, dst_cur) if dst_addr else {}
    if src_est:
        src_est["delta"] = _calc_delta(src_est.get("before_tx"), src_est.get("after_tx"))
    if dst_est:
        dst_est["delta"] = _calc_delta(dst_est.get("before_tx"), dst_est.get("after_tx"))

    return {
        "asset": asset.code,
        "txid": txid or (target_ev.txid if target_ev else ""),
        "amount": target_ev.amount if target_ev else None,
        "symbol": target_ev.symbol if target_ev else asset.symbol,
        "dt_utc": target_ev.dt_utc if target_ev else "",
        "sender": {"address": src_addr, **src_est},
        "recipient": {"address": dst_addr, **dst_est},
    }


def save_session(command_name: str, payload: dict[str, Any]) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    run_dir = RUNS_DIR / f"{stamp}_{command_name}"
    run_dir.mkdir(parents=True, exist_ok=True)
    report_path = run_dir / "report.json"
    report_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return report_path


def export_rows_xlsx_or_csv(rows: list[dict[str, Any]], headers: list[str], out_xlsx: str) -> Path:
    target = Path(out_xlsx)
    if target.suffix.lower() != ".xlsx":
        target = target.with_suffix(".xlsx")
    try:
        import openpyxl  # type: ignore

        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "macrypto"
        ws.append(headers)
        for r in rows:
            ws.append([r.get(h, "") for h in headers])
        target.parent.mkdir(parents=True, exist_ok=True)
        wb.save(target)
        return target
    except ImportError:
        fallback_csv = target.with_suffix(".csv")
        fallback_csv.parent.mkdir(parents=True, exist_ok=True)
        with fallback_csv.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=headers)
            writer.writeheader()
            for r in rows:
                writer.writerow({h: r.get(h, "") for h in headers})
        console.print(f"[yellow]openpyxl не установлен — данные сохранены в CSV:[/] {fallback_csv}")
        return fallback_csv


async def run_ext_cli(args: argparse.Namespace) -> int:
    settings = Settings()
    tags = TagStore()
    client = BlockchainClient(settings)
    try:
        if args.command == "funders":
            asset = get_asset(args.asset)
            events_by_addr: dict[str, list[TransferEvent]] = {}
            for addr in args.addresses:
                events_by_addr[addr] = await client.fetch_address_transfers(asset, addr, limit=args.limit)

            common = find_common_funders(events_by_addr, min_amount=args.min_amount)
            table = Table(title=f"Общие источники финансирования ({asset.code})")
            table.add_column("Источник")
            table.add_column("Целей", justify="right")
            table.add_column("TX", justify="right")
            table.add_column("Сумма", justify="right")
            table.add_column("Кому переводил")
            for row in common:
                targets_fmt = ", ".join(_fmt_addr(t, tags) for t in row["funded_targets"])
                table.add_row(
                    _fmt_addr(row["funder"], tags),
                    str(row["funded_targets_count"]),
                    str(row["tx_count"]),
                    f"{row['total_amount']:g} {asset.symbol}",
                    targets_fmt,
                )
            console.print(table)

            saved = save_session("funders", {"asset": asset.code, "targets": args.addresses, "funders": common})
            console.print(f"[dim]Сессия сохранена: {saved}[/]")
            if args.out_xlsx:
                flat = [{**r, "funded_targets": ", ".join(r["funded_targets"])} for r in common]
                export_rows_xlsx_or_csv(
                    flat,
                    ["funder", "funded_targets_count", "tx_count", "total_amount", "funded_targets"],
                    args.out_xlsx,
                )
            return 0

        if args.command == "fanout":
            asset = get_asset(args.asset)
            evs = await client.fetch_address_transfers(asset, args.address, limit=args.limit)
            clusters = detect_fanout(
                evs,
                source_address=args.address,
                window_sec=args.window,
                min_recipients=args.min_recipients,
                min_amount=args.min_amount,
            )
            table = Table(title=f"Веерные выплаты с {_fmt_addr(args.address, tags)}")
            table.add_column("Начало (UTC)")
            table.add_column("Конец (UTC)")
            table.add_column("Получателей", justify="right")
            table.add_column("TX", justify="right")
            table.add_column("Сумма", justify="right")
            for c in clusters:
                table.add_row(
                    c["start_utc"],
                    c["end_utc"],
                    str(c["unique_recipients"]),
                    str(c["tx_count"]),
                    f"{c['total_amount']:g} {asset.symbol}",
                )
            console.print(table)

            saved = save_session("fanout", {"asset": asset.code, "address": args.address, "clusters": clusters})
            console.print(f"[dim]Сессия сохранена: {saved}[/]")
            if args.out_xlsx:
                flat = [{**c, "recipients": ", ".join(c["recipients"])} for c in clusters]
                export_rows_xlsx_or_csv(
                    flat,
                    ["start_utc", "end_utc", "unique_recipients", "tx_count", "total_amount", "recipients"],
                    args.out_xlsx,
                )
            return 0

        if args.command == "bridge-path":
            asset = get_asset(args.asset)
            paths = await find_bridge_paths(
                client=client,
                asset=asset,
                addr_a=args.addr_a,
                addr_b=args.addr_b,
                max_depth=args.depth,
                min_amount=args.min_amount,
                per_address_limit=args.limit,
                max_paths=args.max_paths,
            )

            flat_rows: list[dict[str, Any]] = []
            table = Table(
                title=f"Хронологические цепочки ({asset.code}): {_fmt_addr(args.addr_a, tags)} -> {_fmt_addr(args.addr_b, tags)}"
            )
            table.add_column("Путь", justify="center")
            table.add_column("Хоп", justify="center")
            table.add_column("Откуда")
            table.add_column("Куда")
            table.add_column("Сумма", justify="right")
            table.add_column("Время (UTC)")
            table.add_column("TXID")

            for p_idx, chain in enumerate(paths, start=1):
                for step in chain:
                    table.add_row(
                        f"#{p_idx}",
                        str(step["hop"]),
                        _fmt_addr(step["sender"], tags),
                        _fmt_addr(step["recipient"], tags),
                        f"{step['amount']:g} {step['symbol']}",
                        step["dt_utc"],
                        step["txid"],
                    )
                    flat_rows.append({"path_id": p_idx, **step})

            console.print(table)
            if not paths:
                console.print("[yellow]Хронологических цепочек в заданных лимитах глубины/истории не найдено.[/]")

            saved = save_session(
                "bridge_path",
                {
                    "asset": asset.code,
                    "addr_a": args.addr_a,
                    "addr_b": args.addr_b,
                    "depth": args.depth,
                    "paths": paths,
                },
            )
            console.print(f"[dim]Сессия сохранена: {saved}[/]")
            if args.out_xlsx:
                export_rows_xlsx_or_csv(
                    flat_rows,
                    ["path_id", "hop", "sender", "recipient", "amount"symbol", "dt_utc", "txid"],
                    args.out_xlsx,
                )
            return 0

        if args.command == "time-link":
            asset = get_asset(args.asset)
            evs_a = await client.fetch_address_transfers(asset, args.addr_a, limit=args.limit)
            evs_b = await client.fetch_address_transfers(asset, args.addr_b, limit=args.limit)
            links = find_time_links(
                events_a=evs_a,
                events_b=evs_b,
                addr_a=args.addr_a,
                addr_b=args.addr_b,
                max_gap_sec=args.max_gap,
                min_amount=args.min_amount,
                amount_tolerance=args.amount_tol,
            )

            table = Table(
                title=f"Временные связки ({asset.code}): {_fmt_addr(args.addr_a, tags)} <-> {_fmt_addr(args.addr_b, tags)}"
            )
            table.add_column("Разрыв (с)", justify="right")
            table.add_column("A: Время / Напр. / Сумма")
            table.add_column("B: Время / Напр. / Сумма")
            table.add_column("Δ Сумм %", justify="right")
            table.add_column("TXID A / TXID B")

            for item in links:
                sym = item["symbol"] or asset.symbol
                table.add_row(
                    str(item["gap_sec"]),
                    f"{item['dt_a_utc']} | {item['dir_a']} | {item['amount_a']:g} {sym}",
                    f"{item['dt_b_utc']} | {item['dir_b']} | {item['amount_b']:g} {sym}",
                    f"{item['amount_diff_pct']:g}%",
                    f"{item['txid_a']} / {item['txid_b']}",
                )
            console.print(table)
            if not links:
                console.print("[yellow]Близких по времени и сумме операций в заданном окне не найдено.[/]")

            saved = save_session(
                "time_link",
                {
                    "asset": asset.code,
                    "addr_a": args.addr_a,
                    "addr_b": args.addr_b,
                    "max_gap_sec": args.max_gap,
                    "amount_tolerance": args.amount_tol,
                    "links": links,
                },
            )
            console.print(f"[dim]Сессия сохранена: {saved}[/]")
            if args.out_xlsx:
                export_rows_xlsx_or_csv(
                    links,
                    [
                        "gap_sec",
                        "dt_a_utc",
                        "dir_a",
                        "amount_a",
                        "txid_a",
                        "dt_b_utc",
                        "dir_b",
                        "amount_b",
                        "txid_b",
                        "symbol",
                        "amount_diff_pct",
                    ],
                    args.out_xlsx,
                )
            return 0

        if args.command == "tx-balances":
            asset = get_asset(args.asset)
            info = await inspect_tx_balances(
                client=client,
                asset=asset,
                txid=args.txid,
                seed_address=args.address,
                sender=args.sender,
                recipient=args.recipient,
                limit=args.limit,
            )
            table = Table(title=f"Балансы по транзакции ({asset.code})")
            table.add_column("Роль")
            table.add_column("Адрес")
            table.add_column("До TX (оценка)", justify="right")
            table.add_column("После TX (оценка)", justify="right")
            table.add_column("Изменение (Δ)", justify="right")
            table.add_column("Текущий баланс", justify="right")

            for role, key in (("Отправитель", "sender"), ("Получатель", "recipient")):
                side = info[key]
                if not side.get("address"):
                    continue
                table.add_row(
                    role,
                    _fmt_addr(side["address"], tags),
                    f"{side['before_tx']:g} {info['symbol']}" if side.get("before_tx") is not None else "—",
                    f"{side['after_tx']:g} {info['symbol']}" if side.get("after_tx") is not None else "—",
                    _fmt_delta(side.get("delta"), info["symbol"]),
                    f"{side['current']:g} {info['symbol']}" if side.get("current") is not None else "—",
                )
            console.print(table)
            saved = save_session("tx_balances", info)
            console.print(f"[dim]Сессия сохранена: {saved}[/]")
            if args.out_xlsx:
                rows = [
                    {"role": "sender", **info["sender"], "txid": info["txid"], "symbol": info["symbol"]},
                    {"role": "recipient", **info["recipient"], "txid": info["txid"], "symbol": info["symbol"]},
                ]
                export_rows_xlsx_or_csv(
                    rows,
                    ["txid", "role", "address", "before_tx", "after_tx", "delta", "current", "symbol"],
                    args.out_xlsx,
                )
            return 0

        if args.command == "trace-pro":
            asset = get_asset(args.asset)
            edges: list[FlowEdge] = await trace_flows(
                client=client,
                asset=asset,
                start_address=args.address,
                direction=args.direction,
                max_depth=args.depth,
                min_amount=args.min_amount,
                per_address_limit=args.limit,
            )
            seen_tx: set[str] = set()
            clean_edges: list[FlowEdge] = []
            for e in edges:
                if args.dedup_tx and e.txid and e.txid in seen_tx:
                    continue
                if e.txid:
                    seen_tx.add(e.txid)
                clean_edges.append(e)

            table = Table(title=f"Трассировка ({args.direction.upper()}): {len(clean_edges)} связей")
            table.add_column("Хоп", justify="center")
            table.add_column("Откуда")
            table.add_column("Куда")
            table.add_column("Сумма", justify="right")
            table.add_column("TXID")
            for e in clean_edges:
                table.add_row(
                    str(e.depth),
                    _fmt_addr(e.sender, tags),
                    _fmt_addr(e.recipient, tags),
                    f"{e.amount:g} {e.symbol}",
                    e.txid,
                )
            console.print(table)

            saved = save_session(
                "trace_pro",
                {"asset": asset.code, "start": args.address, "edges": [e.__dict__ for e in clean_edges]},
            )
            console.print(f"[dim]Сессия сохранена: {saved}[/]")
            if args.out_xlsx:
                export_rows_xlsx_or_csv(
                    [e.__dict__ for e in clean_edges],
                    ["depth", "direction", "sender", "recipient", "amount", "symbol", "network", "txid", "timestamp"],
                    args.out_xlsx,
                )
            return 0
    finally:
        await client.close()

    return 0


def build_ext_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="macrypto_ext",
        description="Расширение macrypto: funders, fanout, bridge-path, time-link, tx-balances, trace-pro",
    )
    sub = p.add_subparsers(dest="command", required=True)

    p_f = sub.add_parser("funders", help="Найти общих отправителей для нескольких адресов")
    p_f.add_argument("-a", "--asset", required=True)
    p_f.add_argument("addresses", nargs="+", help="2 и более целевых адреса")
    p_f.add_argument("--min-amount", type=float, default=0.0)
    p_f.add_argument("--limit", type=int, default=50)
    p_f.add_argument("--out-xlsx")

    p_fo = sub.add_parser("fanout", help="Найти веерные исходящие выплаты с адреса")
    p_fo.add_argument("-a", "--asset", required=True)
    p_fo.add_argument("address")
    p_fo.add_argument("--window", type=int, default=3600, help="Окно в секундах (по умолчанию 3600)")
    p_fo.add_argument("--min-recipients", type=int, default=3)
    p_fo.add_argument("--min-amount", type=float, default=0.0)
    p_fo.add_argument("--limit", type=int, default=100)
    p_fo.add_argument("--out-xlsx")

    p_bp = sub.add_parser("bridge-path", help="Найти хронологическую цепочку переводов от адреса A к адресу B")
    p_bp.add_argument("-a", "--asset", required=True)
    p_bp.add_argument("addr_a", help="Стартовый адрес A")
    p_bp.add_argument("addr_b", help="Целевой адрес B")
    p_bp.add_argument("--depth", type=int, default=4, help="Максимальная глубина цепочки (по умолчанию 4)")
    p_bp.add_argument("--min-amount", type=float, default=0.0)
    p_bp.add_argument("--limit", type=int, default=30, help="Лимит транзакций на промежуточный адрес")
    p_bp.add_argument("--max-paths", type=int, default=20)
    p_bp.add_argument("--out-xlsx")

    p_tl = sub.add_parser("time-link", help="Найти близкие по времени операции между двумя адресами")
    p_tl.add_argument("-a", "--asset", required=True)
    p_tl.add_argument("addr_a", help="Первый адрес")
    p_tl.add_argument("addr_b", help="Второй адрес")
    p_tl.add_argument("--max-gap", type=int, default=300, help="Макс. разница во времени в секундах (по умолчанию 300)")
    p_tl.add_argument("--amount-tol", type=float, default=0.15, help="Допустимая разница сумм (0.15 = 15%, -1 чтобы отключить)")
    p_tl.add_argument("--min-amount", type=float, default=0.0)
    p_tl.add_argument("--limit", type=int, default=100)
    p_tl.add_argument("--out-xlsx")

    p_tb = sub.add_parser("tx-balances", help="Показать балансы и дельту отправителя и получателя вокруг транзакции")
    p_tb.add_argument("-a", "--asset", required=True)
    p_tb.add_argument("--txid")
    p_tb.add_argument("--address", help="Опорный адрес, если TXID ищется по его истории")
    p_tb.add_argument("--sender")
    p_tb.add_argument("--recipient")
    p_tb.add_argument("--limit", type=int, default=100)
    p_tb.add_argument("--out-xlsx")

    p_tp = sub.add_parser("trace-pro", help="Трассировка с дедупликацией TXID, автосессией и экспортом в XLSX")
    p_tp.add_argument("-a", "--asset", required=True)
    p_tp.add_argument("address")
    p_tp.add_argument("--direction", choices=["out", "in"], default="out")
    p_tp.add_argument("--depth", type=int, default=3)
    p_tp.add_argument("--min-amount", type=float, default=0.0)
    p_tp.add_argument("--limit", type=int, default=25)
    p_tp.add_argument("--dedup-tx", action="store_true")
    p_tp.add_argument("--out-xlsx")

    return p


def main() -> None:
    raise SystemExit(asyncio.run(run_ext_cli(build_ext_parser().parse_args())))


if __name__ == "__main__":
    main()
