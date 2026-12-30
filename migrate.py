"""离线迁移原版 billion-context 的 Pi 会话（SQLite schema 12 → 独立 redb）。"""

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from contextlib import contextmanager
from pathlib import Path

REPO = Path(__file__).resolve().parent


class Skip(Exception):
    """A session which cannot be imported without guessing."""


@contextmanager
def source(path):
    path = path.expanduser().resolve(strict=True)
    wal, journal = (Path(str(path) + suffix) for suffix in ("-wal", "-journal"))
    # A closed WAL database may not open read-only on macOS without -shm.
    # Never ignore an existing WAL, even when the main file looks complete.
    before = path.stat()
    standalone = not wal.exists() and not journal.exists()
    uri = path.as_uri() + "?mode=ro" + ("&immutable=1" if standalone else "")
    db = sqlite3.connect(uri, uri=True)
    try:
        db.execute("PRAGMA query_only = ON")
        db.execute("PRAGMA trusted_schema = OFF")
        db.execute("BEGIN")
        version = db.execute("PRAGMA user_version").fetchone()[0]
        if version != 12:
            raise ValueError(f"旧库版本为 {version}，目前仅支持 SQLite schema 12")
        tables = {
            row[0]
            for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        # egress_usage also exists on legacy sessions; use their stats_json.
        for table in (
            "egress_state",
            "egress_flow",
            "egress_block_state",
            "egress_block_flow",
        ):
            if (
                table in tables
                and db.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone()
            ):
                raise ValueError(
                    "检测到 egress 数据，不能按旧版 messages/blocks 结构迁移"
                )
        yield db
        after = path.stat()
        if standalone and (
            wal.exists()
            or journal.exists()
            or not os.path.samestat(before, after)
            or before.st_mtime_ns != after.st_mtime_ns
        ):
            raise ValueError("运行期间旧库发生变化，请退出旧版服务，换空目录重试")
    finally:
        db.close()


def pi_files(root):
    files = defaultdict(list)
    invalid = 0
    if not root.is_dir():
        raise ValueError(f"找不到 Pi 会话目录：{root}")
    for path in root.rglob("*.jsonl"):
        try:
            with path.open("rb") as stream:
                header = json.loads(stream.readline())
            if (
                not isinstance(header, dict)
                or header.get("type") != "session"
                or not isinstance(header.get("id"), str)
                or not header["id"]
            ):
                raise ValueError
            files[header["id"]].append(path)
        except (ValueError, RecursionError):
            invalid += 1
    return files, invalid


def pi_manager():
    # Official Pi launcher and npm installations, respectively.
    pi = Path(shutil.which("pi") or "~/.pi/agent/bin/pi").expanduser().resolve()
    install = pi.parent.parent / "install"
    current = install / "current-version"
    if current.is_file():
        version = current.read_text().strip()
        if not re.fullmatch(r"[0-9][\w.+-]*", version):
            raise ValueError("Pi 版本文件无效")
        pi = (install / "releases" / version / "node_modules/.bin/pi").resolve()
    for parent in pi.parents:
        if parent.name == "dist" and (parent / "core/session-manager.js").is_file():
            return parent / "core/session-manager.js"
    raise ValueError("未找到 Pi 的 session-manager.js，请先安装 Pi CLI")


@contextmanager
def worker(command):
    # Keep one projector and one writer for the run. No transcripts in temp files.
    with subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE
    ) as proc:
        if proc.stdout.readline().strip() != b"ready":
            raise OSError(f"启动失败：{command[0]}")

        def send(data):
            proc.stdin.write(
                json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode()
                + b"\n"
            )
            proc.stdin.flush()
            reply = proc.stdout.readline()
            if not reply:
                raise OSError(f"子进程异常退出：{command[0]}")
            return reply.strip()

        yield send
        proc.stdin.close()
        if proc.wait():
            raise OSError(f"子进程异常退出：{command[0]}")


def fingerprint(role, kind, text, name=None, call=None):
    return role, kind, hashlib.sha256(text.encode()).digest(), name, call


def keys(record, wire):
    role = record["role"].lower()
    kind, value = next(iter(record["content"].items()))
    if kind == "Text":
        yield fingerprint(role, "text", value)
    elif kind == "Reasoning":
        yield fingerprint(role, "reasoning", value)
        if wire and wire.startswith("{"):
            yield reasoning_key(json.loads(wire))
    else:
        call = value["call_id"]
        for cid in {call, call.split("|", 1)[0]}:
            if kind == "ToolCall":
                yield fingerprint(
                    role, "tool-call", value["arguments"], value["name"], cid
                )
            elif kind == "ToolResult":
                text = value["content"]
                yield fingerprint(role, "tool-result", text, value["name"], cid)
                if wire:
                    plain, images = wire
                    yield fingerprint(role, "tool-result", plain, value["name"], cid)
                    yield fingerprint(role, "tool-result", images, value["name"], cid)
                    yield fingerprint(role, "tool-images", images, value["name"], cid)
                if not text.strip():
                    yield fingerprint(
                        role, "tool-result", "(no tool output)", value["name"], cid
                    )


def reasoning_key(item):
    # Responses can carry encrypted reasoning without any display text.
    return fingerprint("assistant", "signature", json.dumps(item, sort_keys=True))


def legacy_key(msg):
    kind = msg["contentType"]
    item = msg.get("rawResponsesItem")
    if kind == "reasoning" and item:
        return reasoning_key(item)
    text, call = msg["text"], msg.get("toolCallId")
    if kind == "tool-result" and item and isinstance(item.get("output"), list):
        output = item["output"]
        if any(p["type"] == "input_image" for p in output):
            # responsesToCoreWithToolImages strips the images from text, not from output.
            plain = "\n".join(p["text"] for p in output if p["type"] == "input_text")
            full = json.dumps(output, ensure_ascii=False, separators=(",", ":"))
            if (
                item.get("type")
                not in ("function_call_output", "custom_tool_call_output")
                or not call
                or item.get("call_id") != call
                or text not in (plain, full)
            ):
                raise Skip("含图工具结果与原始记录不一致")
            kind, text = "tool-images", full
    return fingerprint(msg["role"], kind, text, msg.get("toolName"), call)


def tool_mismatch(msg, results):
    # Call IDs are diagnostic only: never bind a changed result by its call ID.
    if not results:
        return "找不到同调用的工具结果"
    if len(results) > 1:
        return "同调用有多个工具结果"
    record = results[0]
    tool = record["content"]["ToolResult"]
    if not msg.get("toolName"):
        return "旧工具结果缺工具名"
    if msg["toolName"] != tool["name"]:
        return "工具名不符"
    if record["unrecoverable_payload"]:
        return "含图工具结果不符"
    old, current = msg["text"], tool["content"]
    if old.strip() == current.strip():
        return "工具结果首尾空白不同"
    if old in current or current in old:
        return "工具结果仅部分重合"
    return "同调用工具结果正文不符"


def tool_pairs(parts):
    # Pi Responses may sanitize the entire composite ID when replaying to a
    # different provider. A truncated ID must still identify exactly one pair.
    aliases = defaultdict(list)
    for i, (_, record, _) in enumerate(parts):
        content = record["content"]
        tool = content.get("ToolCall") or content.get("ToolResult")
        if not tool:
            continue
        full = tool["call_id"]
        head = full.split("|", 1)[0]
        ids = {full, head}
        for value in (full, head):
            clean = re.sub(r"[^a-zA-Z0-9_-]", "_", value)[:64]
            ids.update((clean, clean.rstrip("_")))
        for cid in ids:
            if cid:
                aliases[cid].append(i)
    pairs = {}
    for cid, indices in aliases.items():
        if len(indices) != 2:
            continue
        i, j = indices
        call = parts[i][1]["content"].get("ToolCall")
        result = parts[j][1]["content"].get("ToolResult")
        if (
            call
            and result
            and call["call_id"] == result["call_id"]
            and call["name"] == result["name"]
        ):
            pairs[cid] = (call["call_id"], i, j)
    return pairs


def order_candidates(db, sid, state, by_seq, candidates):
    # seq is first ingestion. An unfolded tail and the kernel's last input
    # independently record logical order, including late inserts.
    tail = json.loads(
        db.execute(
            "SELECT tail_json FROM sessions WHERE session_id=?", (sid,)
        ).fetchone()[0]
    )
    seqs = tail.get("tailSeqs") if tail.get("tailFolded") is False else None
    last = state.get("lastPassIds")
    if (
        not last
        and db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='state_fields'"
        ).fetchone()
    ):
        row = db.execute(
            "SELECT value_json FROM state_fields WHERE session_id=? AND field='lastPassIds'",
            (sid,),
        ).fetchone()
        if row:
            last = json.loads(row[0])
    tail_ids = []
    if isinstance(seqs, list) and all(type(i) is int for i in seqs):
        tail_ids = [by_seq[i] for i in seqs if i in by_seq]
    order = None
    source = "入库顺序"
    for label, ids in (("tailSeqs", tail_ids), ("lastPassIds", last)):
        if not isinstance(ids, list):
            continue
        current = [raw for raw in ids if raw in candidates]
        if len(current) != len(candidates) or len(set(current)) != len(candidates):
            continue
        if order is not None and order != current:
            raise Skip("旧库 tailSeqs 与 lastPassIds 的消息顺序不一致")
        order, source = current, label
    if order is None:
        return candidates, source
    return {raw: candidates[raw] for raw in order}, source


def match_order(candidates, parts, independent):
    # Detached originals and verified tool pairs have a unique Pi position.
    matched, conflicts = {}, defaultdict(list)
    previous = -1
    for raw, (ref, options) in candidates.items():
        if raw in independent:
            matched[raw] = options[0]
            continue
        j = bisect_right(options, previous)
        if j == len(options):
            kind = next(iter(parts[options[0]][1]["content"]))
            conflicts[f"消息顺序冲突（{kind}）"].append(ref)
            continue
        previous = matched[raw] = options[j]
    if conflicts:
        return None, conflicts
    end = len(parts)
    for raw, (_, options) in reversed(candidates.items()):
        if raw in independent:
            continue
        end = options[bisect_left(options, end) - 1]
        if matched[raw] != end:
            conflicts["重复消息无法唯一定位"].append(candidates[raw][0])
    claimed = set()
    for raw, pos in matched.items():
        if pos in claimed:
            kind = next(iter(parts[pos][1]["content"]))
            conflicts[f"多条旧消息指向同一条 Pi 消息（{kind}）"].append(
                candidates[raw][0]
            )
        claimed.add(pos)
    return matched, conflicts


def message_rows(db, sid, required, by_raw, blocked, issues, resolve):
    # Prefer live rows; only look up gaps in active folds and their children.
    missing = dict(required)
    query = """
        SELECT m.seq, m.msg_id, m.ref, m.ref_num, m.content_hash, c.bytes, m.retired_at
        FROM messages m LEFT JOIN content c ON c.hash=m.content_hash
        WHERE m.session_id=?
    """
    for row in db.execute(
        query + " AND m.retired_at IS NULL AND m.ref IS NOT NULL ORDER BY m.seq", (sid,)
    ):
        missing.pop(row[1], None)
        yield row, resolve(row, f"m{row[3]:05d}" if type(row[3]) is int else "无编号")
    for raw, bid in missing.items():
        rows = db.execute(query + " AND m.msg_id=? ORDER BY m.seq", (sid, raw))
        n = by_raw.get(raw)
        ref = f"m{n:05d}" if n is not None else "BLOCKED"
        label = f"{bid}/{ref}" if n is not None else f"{bid}/无编号"
        # Only equivalent bindings may collapse across archived wire encodings.
        chosen = fallback = binding = None
        for row in rows:
            match = resolve(row, label)
            fallback = row, match
            options = match[-1]
            if not options:
                continue
            candidate = (options[0], (ref, n) if row[2:4] == (None, None) else row[2:4])
            if options[0] != options[-1]:
                issues["退役或未编号原文在当前分支重复"].append(label)
                break
            if binding is not None and binding != candidate:
                issues["历史版本对应多个位置或编号"].append(label)
                break
            chosen, binding = (row, match), candidate
        else:
            if fallback is None:
                issues["旧库缺少消息行"].append(label)
            elif n is None and raw not in blocked:
                issues["摘要原文缺少账本编号"].append(label)
            else:
                yield chosen or fallback


def map_refs(db, sid, parts, diagnose=False, state=None, required=()):
    aligned = state is not None and state.get("refLedgerAligned") is True
    ledger, by_raw, blocked = {}, {}, set()
    for raw, ref, n in db.execute(
        "SELECT raw_id, ref, ref_num FROM refs WHERE session_id=?", (sid,)
    ):
        if raw in by_raw or raw in blocked:
            raise Skip("引用账本中消息 ID 重复")
        if ref == "BLOCKED" and n is None:
            blocked.add(raw)
            continue
        if (
            type(n) is not int
            or not 1 <= n <= 9_999_999
            or ref != f"m{n:05d}"
            or n in ledger
        ):
            raise Skip("引用账本冲突")
        ledger[n] = raw
        by_raw[raw] = n
    dead = {
        n
        for (n,) in db.execute(
            "SELECT ref_num FROM dead_refs WHERE session_id=?", (sid,)
        )
    }
    if not dead.issubset(ledger):
        raise Skip("失效引用不在账本中")
    refs = [None] * max(ledger, default=0)
    moved, recovered = defaultdict(set), {}
    positions = defaultdict(list)
    results, issues = defaultdict(list), defaultdict(list)
    pinned = {}
    for i, (raw, record, wire) in enumerate(parts):
        if raw in pinned:
            raise Skip("Pi 消息 ID 重复")
        pinned[raw] = i
        if diagnose and "ToolResult" in record["content"]:
            call = record["content"]["ToolResult"]["call_id"]
            for cid in {call, call.split("|", 1)[0]}:
                results[cid].append(record)
        for key in keys(record, wire):
            positions[key].append(i)

    pairs = tool_pairs(parts)

    def resolve(row, ref):
        _, raw, _, _, digest, body, _ = row
        if not body or hashlib.sha256(body).hexdigest() != digest:
            detail = f"：{ref}" if diagnose else ""
            raise Skip("旧消息正文缺失或校验失败" + detail)
        msg = json.loads(body)
        if msg["id"] != raw:
            raise Skip("旧消息 ID 不一致")
        key = legacy_key(msg)
        pair = (
            pairs.get(key[-1])
            if msg["contentType"] in ("tool-call", "tool-result")
            else None
        )
        if pair:
            full, i, j = pair
            key = (*key[:-1], full)
            pos = i if msg["contentType"] == "tool-call" else j
            options = [pos] if pos in positions.get(key, ()) else []
        else:
            options = positions.get(key, [])
        if raw in pinned:
            options = [pinned[raw]] if pinned[raw] in options else []
        elif not re.fullmatch(r"h_[0-9a-f]{16}(?:_[0-9]+)?", raw):
            options = []
        return msg, key, pair, options

    paired = defaultdict(list)
    tool_bodies = None
    candidates, assigned, by_seq, detached = {}, set(), {}, {}
    for row, match in message_rows(db, sid, required, by_raw, blocked, issues, resolve):
        seq, raw, ref, n, _, _, retired = row
        extra = retired is not None or ref is None
        if ref is None and n is None:
            n = by_raw.get(raw)
            ref = f"m{n:05d}" if n is not None else "BLOCKED"
        # Protected tool exchanges may be inside an old fold, but own no number.
        if n is None:
            if ref != "BLOCKED" or raw not in blocked:
                raise Skip("受保护消息与账本不一致")
        elif type(n) is not int or not 1 <= n <= 9_999_999 or ref != f"m{n:05d}":
            raise Skip("消息引用与账本不一致：编号格式无效")
        else:
            # restampRefsToLedger changes refs.byRaw, never the frozen messages.ref.
            if aligned and raw in by_raw and by_raw[raw] != n:
                moved[ref].add(raw)
                n = by_raw[raw]
                ref = f"m{n:05d}"
            conflict = None
            if raw in blocked:
                conflict = "消息已受保护"
            elif n in dead:
                conflict = "编号已失效"
            elif n in assigned:
                conflict = "编号重复"
            elif n in ledger and ledger[n] != raw:
                conflict = "编号已指向其他消息"
            elif n not in ledger and raw in by_raw:
                conflict = "消息另有编号，缺少旧版重编标记"
            if conflict:
                detail = f"：{ref}，{conflict}" if diagnose else ""
                raise Skip("消息引用与账本不一致" + detail)
        if raw in candidates:
            raise Skip("旧消息 ID 重复")
        msg, key, pair, options = match
        cid = msg.get("toolCallId")
        if extra and not options:
            origin = "退役" if retired is not None else "未编号"
            kind = key[1]
            if kind not in (
                "text",
                "signature",
                "reasoning",
                "tool-result",
                "tool-call",
                "tool-images",
            ):
                kind = "其他"
            issues[f"{origin}原文（{kind}）与当前分支不符"].append(
                f"{required[raw]}/{ref}"
            )
            continue
        if not options:
            if not diagnose:
                raise Skip("Pi 消息内容或顺序不匹配")
            # ID-free comparisons are diagnostic only. Never use them to bind a ref.
            if cid and tool_bodies is None:
                tool_bodies = {k[:-1] for k in positions if k[-1]}
            if key in positions:
                reason = "正文与 Pi ID 指向不同消息"
            elif cid and not pair and key[:-1] in tool_bodies:
                reason = (
                    "同内容工具调用 ID 不符"
                    if msg["contentType"] == "tool-call"
                    else "同内容工具结果 ID 不符"
                )
            elif msg["contentType"] == "tool-result":
                reason = tool_mismatch(msg, results.get(key[-1]))
            elif msg["contentType"] == "tool-call":
                reason = "工具名或参数不符" if pair else "工具调用未匹配"
            else:
                reason = "正文不符"
            issues[reason].append(ref)
            continue
        if pair:
            paired[pair].append((options[0], raw, cid))
        if extra:
            # Archived rows are absent from the last input, not holes in its order.
            detached[raw] = (ref, options)
        else:
            candidates[raw] = (ref, options)
            by_seq[seq] = raw
        if n is not None:
            assigned.add(n)
            if n not in ledger:
                # Legacy pruning can drop a binding while the live row still carries it.
                recovered[n] = raw
                by_raw[raw] = n
                if n > len(refs):
                    refs.extend([None] * (n - len(refs)))
    independent, duplicates = set(), []
    for (full, i, j), found in paired.items():
        calls = [raw for pos, raw, _ in found if pos == i]
        outputs = [raw for pos, raw, _ in found if pos == j]
        # One live result plus a verified historical encoding of the same Pi pair.
        if (
            len(calls) == 1
            and len(outputs) == 2
            and outputs[0] in candidates
            and outputs[1] in detached
            and all(raw in by_raw for raw in outputs)
        ):
            live, archived = outputs
            duplicates.append((calls[0], live, archived))
            del detached[archived]
            outputs.pop()
        if len(calls) > 1 or len(outputs) > 1:
            raw = found[-1][1]
            issues["同一工具消息被重复引用"].append(
                (candidates.get(raw) or detached[raw])[0]
            )
        elif calls and outputs:
            independent.update((calls[0], outputs[0]))
        elif found[0][2] not in (full, full.split("|", 1)[0]):
            raw = found[0][1]
            issues["改写 ID 的工具配对不完整"].append(
                (candidates.get(raw) or detached[raw])[0]
            )
    if state is not None:
        candidates, source_name = order_candidates(db, sid, state, by_seq, candidates)
    candidates.update(detached)
    matched, order_issues = match_order(candidates, parts, detached)
    if matched is None and independent:
        matched, order_issues = match_order(
            candidates, parts, independent.union(detached)
        )
    issues.update(order_issues)
    if issues:
        summary = "；".join(
            f"{reason} {len(items)} 条，首个 {items[0]}"
            for reason, items in issues.items()
        )
        if diagnose and order_issues and state is not None:
            summary += f"（顺序来源：{source_name}）"
        raise Skip(f"Pi 消息内容或顺序不匹配：{summary}")
    if recovered:
        ids = set(recovered.values())
        names = {f"m{n:05d}" for n in recovered}
        if not names.isdisjoint(moved):
            raise Skip("待补引用与重编前的编号冲突")
        for raw, ref, n in db.execute(
            "SELECT msg_id, ref, ref_num FROM messages WHERE session_id=? AND (retired_at IS NOT NULL OR ref IS NULL)",
            (sid,),
        ):
            if raw in ids or n in recovered or ref in names:
                raise Skip("待补引用与其他旧消息冲突，无法确认账本")
    for _, live, archived in duplicates:
        matched[archived] = matched[live]
    for raw, pos in matched.items():
        if raw in by_raw:
            refs[by_raw[raw] - 1] = pos
    return refs, matched, moved, by_raw, duplicates


def load_blocks(db, sid):
    rows = {
        bid: (active, tier, payload, digest)
        for bid, active, tier, payload, digest in db.execute(
            "SELECT block_id, active, tier, payload_json, covered_hash FROM blocks WHERE session_id=? ORDER BY ord",
            (sid,),
        )
    }
    seen, blocks, required = set(), [], {}

    def visit(bid, root):
        if not isinstance(bid, str) or not re.fullmatch(r"b[1-9]\d*", bid):
            raise Skip("压缩块编号无效")
        if bid in seen or bid not in rows:
            raise Skip(f"{bid} 压缩块缺失、重复或循环引用")
        seen.add(bid)
        active, tier, payload, digest = rows[bid]
        b = json.loads(payload)
        if b.get("blockId") != bid:
            raise Skip(f"{bid} 的 blockId 与旧库不一致")
        if b.get("active") != active or bool(active) != root:
            raise Skip(f"{bid} 的 active 与旧库或父子关系不一致")
        if b.get("tier") != tier or tier not in (1, 2, 3):
            raise Skip(f"{bid} 的 tier 无效或与旧库不一致")
        if not isinstance(b.get("summary"), str) or not b["summary"].strip():
            raise Skip(f"{bid} 的 summary 为空或格式无效")
        if not isinstance(b.get("runId"), str) or not re.fullmatch(
            r"r[1-9]\d*", b["runId"]
        ):
            raise Skip(f"{bid} 的 runId 无效")
        # TS restoredInline marks a tool reply, not a Rust-style unfold.
        if not isinstance(b.get("restoredInline", False), bool):
            raise Skip(f"{bid} 的 restoredInline 格式无效")
        if b.get("retired"):
            raise Skip(f"{bid} 已隐藏（retired），不能作为可见摘要导入")
        for field in ("directMessageIds", "effectiveMessageIds", "directBlockIds"):
            ids = b.get(field)
            if not isinstance(ids, list) or len(set(ids)) != len(ids):
                raise Skip(f"{bid} 的 {field} 格式无效或重复")
        # Match the legacy ingest.ts JSON.stringify field order and UTF-8 bytes.
        coverage = {k: b[k] for k in ("effectiveMessageIds", "directMessageIds")}
        encoded = json.dumps(coverage, ensure_ascii=False, separators=(",", ":"))
        if hashlib.sha256(encoded.encode()).hexdigest() != digest:
            raise Skip(f"{bid} 的 covered_hash 与覆盖清单不符")
        if not b["effectiveMessageIds"]:
            raise Skip(f"{bid} 的 effectiveMessageIds 为空")
        for child in b["directBlockIds"]:
            visit(child, False)
            if rows[child][1] > tier:
                raise Skip(f"{bid} 的子块 {child} 层级过高")
        blocks.append(b)
        for raw in b["effectiveMessageIds"]:
            if root or raw not in required:
                required[raw] = bid

    for bid, (active, _, _, _) in rows.items():
        if active:
            visit(bid, True)
    return blocks, required


def convert_blocks(rows, positions, messages, moved, by_raw, duplicates, retired=()):
    claims = Counter(
        raw for b in rows if b["active"] for raw in b["effectiveMessageIds"]
    )
    blocks, owners, lineage = [], {}, {}
    for b in rows:
        bid = b["blockId"]
        ids = b["effectiveMessageIds"]
        # TS prunes by the final effective list. A child's old coverage cannot
        # widen its parent; direct ancestry only disambiguates overlapping roots.
        direct = set(b["directMessageIds"])
        for child in b["directBlockIds"]:
            direct.update(lineage.pop(child))
        if b["active"]:
            ids = [raw for raw in ids if claims[raw] == 1 or raw in direct]
            overlap = owners.keys() & set(ids)
            if overlap:
                raise Skip(f"{bid} 与其他活跃块重复覆盖 {len(overlap)} 条原文")
            owners.update(dict.fromkeys(ids, bid))
        else:
            lineage[bid] = direct.intersection(ids)
        blocks.append(
            {
                "id": bid,
                "run": int(b["runId"][1:]),
                "tier": f"T{b['tier']}",
                "topic": b.get("topic"),
                "summary": b["summary"],
                "direct": ids,
                "effective": ids,
                "direct_blocks": b["directBlockIds"],
                "compressed_tokens": b["compressedTokens"],
                "created_at": b["createdAt"],
                "survived": b["survivedCount"],
                "generation": b["generation"].capitalize(),
                "active": bool(b["active"]),
                "expanded": False,
                "restored_inline": False,
                "span": [b["startRef"], b["endRef"]],
                "compress_call_id": b.get("compressCallId"),
            }
        )

    # Give the result to its call's fold, not to a second fold of the replay.
    aliases, primary_by_alias = {}, {}
    for call, live, archived in duplicates:
        choices = [raw for raw in (live, archived) if raw in owners]
        if len(choices) == 2 and owners[live] != owners[archived]:
            choices = [raw for raw in choices if owners[raw] == owners.get(call)]
        if not choices:
            raise Skip(f"工具结果归属不明：m{by_raw[archived]:05d}")
        primary = min(choices, key=by_raw.get)
        alias = live if primary == archived else archived
        primary_by_alias[alias] = primary
        aliases[f"m{by_raw[alias]:05d}"] = f"m{by_raw[primary]:05d}"
    missing = claims.keys() - owners.keys() - primary_by_alias.keys()
    if missing:
        raise Skip(f"压缩块覆盖关系不完整：{len(missing)} 条原文没有直接归属")
    for b in blocks:
        original = b["effective"]
        if b["active"]:
            kept = [raw for raw in original if raw not in primary_by_alias]
        else:
            # Lookup-only aliases cannot serve as Rust span boundaries.
            kept = [primary_by_alias.get(raw, raw) for raw in original]
        if not kept:
            raise Skip(f"{b['id']} 没有独立覆盖的原文")
        span = b["span"]
        for i, edge in enumerate((min, max)):
            # Never restamp twice: old numbers can overlap the current ledger.
            if (
                span[i] in aliases
                or (span[i] in moved and not moved[span[i]].isdisjoint(original))
                or (
                    not b["active"]
                    and span[i] in retired
                    and all(k in by_raw for k in kept)
                )
            ):
                n = edge(by_raw[k] for k in kept if k in by_raw)
                span[i] = f"m{n:05d}"
        # SyncBlocks needs an original anchor even for a pure T2/T3 merge.
        b["direct"] = b["effective"] = list(
            dict.fromkeys(messages[positions[k]]["id"] for k in kept)
        )
    return blocks, aliases


def convert(db, sid, target, path, project, diagnose=False):
    before = path.stat()
    parts = json.loads(project([str(path), target]))
    after = path.stat()
    if (
        not parts
        or not os.path.samestat(before, after)
        or before.st_mtime_ns != after.st_mtime_ns
    ):
        raise Skip("Pi 文件变化、格式不支持或当前分支为空")
    last, block, run, stats, state = db.execute(
        """
        SELECT updated_at, next_block_id, next_run_id, stats_json, kstate_json
        FROM sessions WHERE session_id=?
    """,
        (sid,),
    ).fetchone()
    state = json.loads(state)
    rows, required = load_blocks(db, sid)
    refs, positions, moved, by_raw, duplicates = map_refs(
        db, sid, parts, diagnose, state, required
    )
    # A consumed block's requested edge can outlive the row it named. Keep
    # the retired number reserved; only the child's verified coverage can re-anchor it.
    retired = set()
    if any(not b["active"] for b in rows):
        retired = {
            ref
            for raw, ref, n in db.execute(
                """SELECT msg_id, ref, ref_num FROM messages
                   WHERE session_id=? AND retired_at IS NOT NULL AND ref_num IS NOT NULL
                     AND ref_num NOT IN (SELECT ref_num FROM dead_refs WHERE session_id=?)""",
                (sid, sid),
            )
            if raw not in positions and by_raw.get(raw) == n and ref == f"m{n:05d}"
        }
    messages = [part[1] for part in parts]
    blocks, aliases = convert_blocks(
        rows, positions, messages, moved, by_raw, duplicates, retired
    )
    usage = json.loads(stats)
    kernel = state.get("stats", {})
    return {
        "session": target,
        "messages": messages,
        "refs": refs,
        **({"aliases": aliases} if aliases else {}),
        "blocks": blocks,
        "last_seen": last,
        "next_block": block,
        "next_run": run,
        "requests": usage.get("requests", 0),
        "input_tokens": usage.get("inputTokens", 0),
        "cached_tokens": usage.get("cachedTokens", 0),
        "output_tokens": usage.get("outputTokens", 0),
        "cache_samples": usage.get("cacheSamples", 0),
        "stats": {
            "tokens_compressed": kernel.get("tokensCompressed", 0),
            "compression_count": kernel.get("compressionCount", len(blocks)),
            "absorbed_tokens": kernel.get("absorbedTokens", 0),
            "stored_count": kernel.get("storedCount", 0),
            "retrieval_count": kernel.get("retrievalCount", 0),
        },
    }


def destination(root):
    root = root.expanduser().resolve()
    marker = root / ".bili-pi-migration"
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if marker.is_symlink():
        raise ValueError("迁移标记不能是符号链接")
    if not marker.is_file():
        if any(root.iterdir()):
            raise ValueError("目标目录非空，请使用独立空目录，不要指向现有库")
        marker.touch(mode=0o600, exist_ok=False)
    if (root / "pi").is_symlink() or (root / "pi/sessions.redb").is_symlink():
        raise ValueError("目标库不能是符号链接")
    return root / "pi"


def migrate(db, args):
    files, invalid = pi_files(args.pi_dir.expanduser())
    sessions = list(
        db.execute("""
        SELECT s.session_id, MIN(c.conversation_id), COUNT(c.conversation_id)
        FROM sessions s LEFT JOIN conversations c ON c.session_id=s.session_id AND c.namespace='pi'
        WHERE s.namespace='pi' GROUP BY s.session_id
    """)
    )
    if not sessions:
        raise ValueError("旧库中没有 Pi 会话")
    targets = Counter(alias or sid for sid, alias, _ in sessions)
    if args.session:
        wanted = set(args.session)
        missing = wanted.difference(targets)
        if missing:
            raise ValueError(f"旧库未找到 Pi 会话：{sorted(missing)!r}")
        sessions = [
            (sid, alias, count)
            for sid, alias, count in sessions
            if (alias or sid) in wanted
        ]
    engine = os.getenv("BILI_RS_BIN") or REPO / "target/release/billion-context-proxy"
    if b"pi-import" not in subprocess.check_output([engine, "--help"]):
        raise ValueError("请先编译支持 pi-import 的新版 Rust 引擎")
    node = (
        shutil.which("node")
        or Path(os.getenv("XDG_DATA_HOME") or "~/.local/share").expanduser()
        / "pi-node/current/bin/node"
    )
    counts, skipped, tiers = Counter(), Counter(), Counter()
    active = {
        sid: db.execute(
            "SELECT COUNT(*) FROM blocks WHERE session_id=? AND active=1", (sid,)
        ).fetchone()[0]
        for sid, _, _ in sessions
    }
    total = sum(active.values())
    print(
        f"旧库：{len(sessions)} 个 Pi 会话，{total} 个活跃块；无效 Pi 文件头：{invalid}",
        flush=True,
    )
    with worker([node, REPO / "plugins/pi/migrate.mjs", pi_manager()]) as project:
        dest = "--dry-run" if args.dry_run else destination(args.output)
        with worker([engine, "pi-import", dest]) as write:
            for i, (sid, alias, count) in enumerate(sessions, 1):
                target = alias or sid
                if i % 100 == 0:
                    print(
                        f"正在处理第 {i}/{len(sessions)} 个会话…",
                        file=sys.stderr,
                        flush=True,
                    )
                try:
                    paths = files.get(target, [])
                    if count > 1 or targets[target] != 1 or len(paths) > 1:
                        raise Skip("会话 ID 重复或映射不唯一")
                    if not paths:
                        raise Skip("未找到 Pi 文件")
                    try:
                        data = convert(
                            db, sid, target, paths[0], project, bool(args.session)
                        )
                    except (
                        ValueError,
                        KeyError,
                        TypeError,
                        AttributeError,
                        RecursionError,
                    ) as err:
                        raise Skip("旧记录损坏或字段不兼容") from err
                    status = write(data).decode()
                    if status == "conflict":
                        raise Skip("目标已存在不同数据，不覆盖")
                    if status == "duplicate Pi ref" and data.get("aliases"):
                        raise Skip("当前引擎不支持工具结果别名，请重新编译 Rust 引擎")
                    if status not in ("valid", "imported", "existing"):
                        raise Skip(f"引擎校验失败：{status}")
                    tiers.update(b["tier"] for b in data["blocks"] if b["active"])
                    counts[status] += 1
                    if args.session:
                        aliases = len(data.get("aliases", {}))
                        print(
                            f"{target!r}：{status}，活跃块 {active[sid]}，工具结果别名 {aliases}",
                            flush=True,
                        )
                    del data
                except Skip as reason:
                    skipped[str(reason)] += 1
                    if args.details or args.session:
                        print(f"{target!r}：{reason}", flush=True)
    if args.dry_run:
        print(f"预检查通过：{counts['valid']}；未写入 redb")
    else:
        print(
            f"已写入并回读：{counts['imported']}；已存在且复核一致：{counts['existing']}；目录：{dest}"
        )
    print(
        f"活跃块：{sum(tiers.values())}/{total}（T1 {tiers['T1']} / T2 {tiers['T2']} / T3 {tiers['T3']}）；跳过会话：{sum(skipped.values())}"
    )
    if not args.session:
        for reason, n in skipped.most_common():
            print(f"  {reason}：{n}")
    return 2 if skipped else 0


def main():
    data = Path(os.getenv("XDG_DATA_HOME") or "~/.local/share")
    old = Path(os.getenv("BILI_SESSIONS_DIR") or data / "billion-context/sessions")
    agent = Path(os.getenv("PI_CODING_AGENT_DIR") or "~/.pi/agent")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="只读检查，不创建目标库")
    parser.add_argument(
        "--db", type=Path, default=old / "index.db", help="旧版 SQLite 文件"
    )
    parser.add_argument(
        "--pi-dir", type=Path, default=agent / "sessions", help="Pi JSONL 会话目录"
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=data / "bili-rs/migrated-sessions",
        help="独立迁移目录",
    )
    parser.add_argument("--details", action="store_true", help="列出跳过的 Pi 会话 ID")
    parser.add_argument(
        "--session",
        nargs="+",
        action="extend",
        metavar="ID",
        help="只处理指定 Pi 会话并列出诊断结果",
    )
    args = parser.parse_args()
    os.umask(0o077)
    try:
        with source(args.db) as db:
            return migrate(db, args)
    except (OSError, sqlite3.Error, ValueError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"迁移中止：{exc}\n")


if __name__ == "__main__":
    sys.exit(main())
