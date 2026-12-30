"""Offline smoke test: python3 test_migrate.py (requires Pi, Node and the built proxy)."""

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import migrate


class MigrationTest(unittest.TestCase):
    def projector(self):
        node = (
            shutil.which("node")
            or Path(os.getenv("XDG_DATA_HOME", "~/.local/share")).expanduser()
            / "pi-node/current/bin/node"
        )
        return migrate.worker(
            [node, migrate.REPO / "plugins/pi/migrate.mjs", migrate.pi_manager()]
        )

    def test_responses_tool_image(self):
        image = "A" * 2048
        digest = hashlib.sha256(image.encode()).hexdigest()
        old = (
            '[{"type":"input_text","text":"view"},{"type":"input_image","detail":"auto","image_url":"data:image/png;base64,{$media:'
            + digest
            + '}"}]'
        )
        msg = {
            "role": "toolResult",
            "toolCallId": "call|item",
            "toolName": "read",
            "timestamp": 1,
            "content": [
                {"type": "text", "text": "view"},
                {"type": "image", "mimeType": "image/png", "data": image},
            ],
        }
        with tempfile.TemporaryDirectory() as root, self.projector() as project:
            path = Path(root) / "session.jsonl"
            entries = [
                {"type": "session", "id": "native", "version": 3, "cwd": root},
                {"type": "message", "id": "a", "parentId": None, "message": msg},
            ]
            path.write_text("\n".join(map(json.dumps, entries)))
            ((_, record, wire),) = json.loads(project([str(path), "native"]))
        keys = set(migrate.keys(record, wire))

        def key(text):
            return migrate.fingerprint("tool", "tool-result", text, "read", "call")

        self.assertIn(key(old), keys)
        self.assertNotIn(key(old.replace(digest, "0" * 64)), keys)
        # The TS proxy keeps just the text in the message, images in the sidecar.
        item = {
            "type": "function_call_output",
            "call_id": "call",
            "output": json.loads(old),
        }
        legacy = {
            "role": "tool",
            "contentType": "tool-result",
            "toolName": "read",
            "toolCallId": "call",
            "text": "view",
            "rawResponsesItem": item,
        }
        self.assertIn(migrate.legacy_key(legacy), keys)
        self.assertIn(migrate.legacy_key(dict(legacy, text=old)), keys)
        with self.assertRaises(migrate.Skip):
            migrate.legacy_key(dict(legacy, text="changed"))
        with self.assertRaises(migrate.Skip):
            migrate.legacy_key(dict(legacy, toolCallId="other"))
        item["output"] = json.loads(old.replace(digest, "0" * 64))
        self.assertNotIn(migrate.legacy_key(legacy), keys)
        self.assertIn(
            key("view\n(tool image omitted: model does not support images)"), keys
        )

    def test_replayed_tool_pairs(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE messages(session_id,seq,msg_id,ref,ref_num,content_hash,retired_at);
            CREATE TABLE refs(session_id,raw_id,ref,ref_num);
            CREATE TABLE dead_refs(session_id,ref_num);
            CREATE TABLE content(hash,bytes);
        """)
        full = "call_A|fc_" + "x" * 70
        wire = full.replace("|", "_")[:64]
        parts = []
        for n, (role, kind, text, call) in enumerate(
            [
                ("user", "text", "begin", None),
                ("assistant", "tool-call", "{}", full),
                ("tool", "tool-result", "original", full),
                ("user", "text", "end", None),
            ],
            1,
        ):
            raw, ref = f"h_{n:016x}", f"m{n:05d}"
            msg = {"id": raw, "role": role, "contentType": kind, "text": text}
            content = {"Text": text}
            if call:
                msg.update(toolName="read", toolCallId=wire)
                tool = {"name": "read", "call_id": call}
                if kind == "tool-call":
                    content = {"ToolCall": dict(tool, arguments=text)}
                else:
                    content = {"ToolResult": dict(tool, content=text)}
            parts.append((str(n), {"role": role.title(), "content": content}, None))
            body = json.dumps(msg).encode()
            digest = hashlib.sha256(body).hexdigest()
            db.execute("INSERT INTO content VALUES(?,?)", (digest, body))
            db.execute("INSERT INTO refs VALUES('s',?,?,?)", (raw, ref, n))
            db.execute(
                "INSERT INTO messages VALUES('s',?,?,?,?,?,NULL)",
                (n, raw, ref, n, digest),
            )

        def match():
            return migrate.map_refs(db, "s", parts)[0]

        self.assertEqual(match(), [0, 1, 2, 3])
        # The legacy store assigns a late absolute seq to a re-encoded result.
        db.execute("UPDATE messages SET seq=5 WHERE ref_num=3")
        self.assertEqual(match(), [0, 1, 2, 3])
        db.execute("UPDATE messages SET seq=6 WHERE ref_num=1")
        with self.assertRaisesRegex(migrate.Skip, "顺序冲突（Text）"):
            match()
        db.execute("UPDATE messages SET seq=1 WHERE ref_num=1")
        result = parts[2][1]["content"]["ToolResult"]
        result["content"] = "different"
        with self.assertRaises(migrate.Skip):
            match()
        result["content"] = "original"
        other = dict(result, call_id=full + "y")
        parts.append(
            ("other", {"role": "Tool", "content": {"ToolResult": other}}, None)
        )
        with self.assertRaises(migrate.Skip):
            match()
        with self.assertRaisesRegex(migrate.Skip, "同内容工具结果 ID 不符"):
            migrate.map_refs(db, "s", parts, diagnose=True)
        parts.pop()
        # The old snapshot and an archived fold can name the very same result.
        old, live, call = (f"h_{n:016x}" for n in (3, 5, 2))
        db.execute("UPDATE messages SET retired_at=7 WHERE ref_num=3")
        replay = json.dumps(
            {
                "id": live,
                "role": "tool",
                "contentType": "tool-result",
                "text": "original",
                "toolCallId": wire,
                "toolName": "read",
            }
        ).encode()
        digest = hashlib.sha256(replay).hexdigest()
        db.execute("INSERT INTO content VALUES(?,?)", (digest, replay))
        db.execute("INSERT INTO refs VALUES('s',?,'m00005',5)", (live,))
        db.execute(
            "INSERT INTO messages VALUES('s',7,?,'m00005',5,?,NULL)", (live, digest)
        )
        refs, positions, moved, by_raw, duplicates = migrate.map_refs(
            db, "s", parts, required={old: "b1"}
        )
        self.assertEqual(refs, [0, 1, 2, 3, 2])
        self.assertEqual(duplicates, [(call, live, old)])
        messages = [dict(part[1], id=part[0]) for part in parts]
        blocks = []
        for i, ids in enumerate(([call, old], [live, f"h_{4:016x}"]), 1):
            bid = f"b{i}"
            blocks.append(
                {
                    "blockId": bid,
                    "runId": f"r{i}",
                    "active": True,
                    "tier": 1,
                    "summary": "test",
                    "generation": "young",
                    "survivedCount": 0,
                    "compressedTokens": 1,
                    "createdAt": 1,
                    "directMessageIds": ids,
                    "effectiveMessageIds": ids,
                    "directBlockIds": [],
                    "startRef": f"m{by_raw[ids[0]]:05d}",
                    "endRef": f"m{by_raw[ids[1]]:05d}",
                },
            )
        converted, aliases = migrate.convert_blocks(
            blocks, positions, messages, moved, by_raw, duplicates
        )
        self.assertEqual(aliases, {"m00005": "m00003"})
        self.assertEqual([b["effective"] for b in converted], [["2", "3"], ["4"]])
        self.assertEqual(converted[1]["span"], ["m00004", "m00004"])
        # A child may still name a result whose old number is now lookup-only.
        child = dict(
            blocks[0],
            blockId="b3",
            active=False,
            directMessageIds=[live],
            effectiveMessageIds=[live],
            startRef="m00005",
            endRef="m00005",
        )
        parent = dict(blocks[0], directBlockIds=["b3"])
        history, _ = migrate.convert_blocks(
            [child, parent, blocks[1]], positions, messages, moved, by_raw, duplicates
        )
        self.assertEqual(history[0]["effective"], ["3"])
        self.assertEqual(history[0]["span"], ["m00003", "m00003"])
        # A neighbour can also list the call, but two direct owners are ambiguous.
        blocks[1]["effectiveMessageIds"] = [call, *blocks[1]["directMessageIds"]]
        self.assertEqual(
            migrate.convert_blocks(
                blocks, positions, messages, moved, by_raw, duplicates
            ),
            (converted, aliases),
        )
        blocks[1]["directMessageIds"] = blocks[1]["effectiveMessageIds"]
        with self.assertRaisesRegex(migrate.Skip, "重复覆盖"):
            migrate.convert_blocks(
                blocks, positions, messages, moved, by_raw, duplicates
            )
        db.execute("UPDATE messages SET retired_at=NULL WHERE ref_num=3")
        with self.assertRaises(migrate.Skip):
            match()
        db.execute("DELETE FROM messages WHERE ref_num IN (3,5)")
        with self.assertRaises(migrate.Skip):
            match()

    def test_resume_and_refuse_changed_input(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        target = root / "import"
        source = root / "index.db"
        db = sqlite3.connect(source)
        self.addCleanup(db.close)
        db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA user_version=12;
            CREATE TABLE sessions(session_id,namespace,updated_at,next_block_id,next_run_id,stats_json,kstate_json,tail_json);
            CREATE TABLE state_fields(session_id,field,value_json);
            CREATE TABLE conversations(namespace,conversation_id,session_id);
            CREATE TABLE messages(session_id,seq,msg_id,ref,ref_num,content_hash,retired_at);
            CREATE TABLE refs(session_id,raw_id,ref,ref_num);
            CREATE TABLE dead_refs(session_id,ref_num);
            CREATE TABLE content(hash,bytes);
            CREATE TABLE blocks(session_id,ord,block_id,active,tier,payload_json,covered_hash);
            INSERT INTO sessions VALUES('old','pi',10,4,4,'{"requests":8}','{}','{}');
            INSERT INTO conversations VALUES('pi','native','old');
            INSERT INTO refs VALUES('old','gone','m00002',2);
            INSERT INTO dead_refs VALUES('old',2);
        """)
        entries = [{"type": "session", "id": "native", "version": 3, "cwd": str(root)}]
        parent = None
        for n, text in [(1, "begin"), (3, "保留原文"), (4, "continue")]:
            raw = "h_0123456789abcdef" if n == 3 else str(n)
            ref = f"m{n:05d}"
            body = json.dumps(
                {"id": raw, "role": "user", "contentType": "text", "text": text}
            ).encode()
            digest = hashlib.sha256(body).hexdigest()
            db.execute("INSERT INTO content VALUES(?,?)", (digest, body))
            db.execute("INSERT INTO refs VALUES('old',?,?,?)", (raw, ref, n))
            db.execute(
                "INSERT INTO messages VALUES('old',?,?,?,?,?,NULL)",
                (n, raw, ref, n, digest),
            )
            message = {"role": "user", "content": text, "timestamp": n}
            entries.append(
                {
                    "type": "message",
                    "id": str(n),
                    "parentId": parent,
                    "message": message,
                }
            )
            parent = str(n)

        def coverage_hash(b):
            encoded = json.dumps(
                {k: b[k] for k in ("effectiveMessageIds", "directMessageIds")},
                separators=(",", ":"),
            )
            return hashlib.sha256(encoded.encode()).hexdigest()

        for tier in range(1, 4):
            start = "m00003" if tier == 1 else f"b{tier - 1}"
            ids = ["h_0123456789abcdef"]
            block = {
                "blockId": f"b{tier}",
                "runId": f"r{tier}",
                "tier": tier,
                "active": tier == 3,
                "summary": f"保留摘要 {tier}",
                "generation": "young",
                "survivedCount": 0,
                "compressedTokens": 30,
                "createdAt": 1,
                "startRef": start,
                "endRef": start,
                "effectiveMessageIds": ids,
                "directMessageIds": ids if tier == 1 else [],
                "directBlockIds": [] if tier == 1 else [start],
            }
            db.execute(
                "INSERT INTO blocks VALUES('old',?,?,?,?,?,?)",
                (
                    tier,
                    block["blockId"],
                    block["active"],
                    tier,
                    json.dumps(block),
                    coverage_hash(block),
                ),
            )
        db.commit()  # Keep the WAL open: ignoring it would miss the entire fixture.
        path = root / "session.jsonl"
        original = "\n".join(map(json.dumps, entries))
        path.write_text(original)

        def run(*args, code=0):
            cmd = [
                sys.executable,
                Path(__file__).with_name("migrate.py"),
                "--db",
                source,
                "--pi-dir",
                root,
                "--output",
                target,
                *args,
            ]
            result = subprocess.run(
                cmd, check=False, capture_output=True, text=True, timeout=30
            )
            self.assertEqual(result.returncode, code, result.stdout + result.stderr)
            return result.stdout

        self.assertIn("T3 1", run("--dry-run"))
        with self.projector() as project:

            def convert():
                return migrate.convert(db, "old", "native", path, project, True)

            original_data = convert()
            # Inline retrieval returns a tool result without deactivating the TS fold.
            for key, value in (
                ("restoredInline", True),
                ("retired", True),
                ("runId", ""),
            ):
                db.execute(
                    "UPDATE blocks SET payload_json=? WHERE block_id='b3'",
                    (json.dumps(dict(block, **{key: value})),),
                )
                if key == "restoredInline":
                    self.assertEqual(convert(), original_data)
                else:
                    with self.assertRaisesRegex(migrate.Skip, f"b3.*{key}"):
                        convert()
            db.rollback()
            # A consumed child still records its old coverage. Only the parent's
            # own effective list may hide original messages on the Pi branch.
            parent = dict(
                block,
                startRef="m00004",
                endRef="m00004",
                directMessageIds=["4"],
                effectiveMessageIds=["4"],
            )
            db.execute(
                "UPDATE blocks SET payload_json=?, covered_hash=? WHERE block_id='b3'",
                (json.dumps(parent), coverage_hash(parent)),
            )
            db.execute("UPDATE messages SET retired_at=7 WHERE seq=3")
            partial = convert()
            self.assertEqual(partial["blocks"][:2], original_data["blocks"][:2])
            self.assertEqual(
                partial["blocks"][2]["effective"], [partial["messages"][2]["id"]]
            )
            self.assertEqual(partial["refs"], original_data["refs"])
            db.execute("UPDATE blocks SET covered_hash='bad' WHERE block_id='b3'")
            with self.assertRaisesRegex(migrate.Skip, "b3.*covered_hash"):
                convert()
            db.rollback()
            # A child can still cite a retired message outside its final coverage.
            db.execute("INSERT INTO refs VALUES('old','retired','m00005',5)")
            db.execute(
                "INSERT INTO messages VALUES('old',5,'retired','m00005',5,'unused',7)"
            )
            child = json.loads(
                db.execute(
                    "SELECT payload_json FROM blocks WHERE block_id='b1'"
                ).fetchone()[0]
            )
            child["endRef"] = "m00005"
            db.execute(
                "UPDATE blocks SET payload_json=? WHERE block_id='b1'",
                (json.dumps(child),),
            )
            expected = dict(original_data, refs=[*original_data["refs"], None])
            self.assertEqual(convert(), expected)
            db.execute(
                "UPDATE blocks SET payload_json=? WHERE block_id='b3'",
                (json.dumps(dict(block, startRef="m00005")),),
            )
            self.assertEqual(convert()["blocks"][2]["span"][0], "m00005")
            db.execute("INSERT INTO dead_refs VALUES('old',5)")
            self.assertEqual(convert()["blocks"][0]["span"][1], "m00005")
            db.rollback()
            # Two refs pointing to the same text are not a tool-result alias.
            engine = (
                os.getenv("BILI_RS_BIN")
                or migrate.REPO / "target/release/billion-context-proxy"
            )
            with migrate.worker([engine, "pi-import", "--dry-run"]) as check:
                self.assertEqual(check(partial), b"valid")
                invalid = [
                    dict(b, span=["m00002", "b8"]) for b in original_data["blocks"]
                ]
                report = check(
                    dict(original_data, blocks=invalid, next_block=3, next_run=3)
                ).decode()
                self.assertIn("startRef: 3", report)
                self.assertIn("b1=m00002", report)
                self.assertIn("endRef: 3", report)
                self.assertIn("b1=b8", report)
                self.assertIn("next_block", report)
                self.assertIn("next_run", report)
                self.assertNotIn("保留摘要", report)
                duplicate = dict(original_data, refs=[0, 1, 1, 2])
                self.assertEqual(check(duplicate), b"duplicate Pi ref")
                duplicate["aliases"] = {"m00002": "m00003"}
                self.assertEqual(check(duplicate), b"invalid Pi tool result alias")
            db.execute("UPDATE messages SET retired_at=7 WHERE seq=3")
            self.assertEqual(convert(), original_data)
            # A second tombstone can have the same logical ID but different bytes.
            raw = "h_0123456789abcdef"
            body = json.dumps(
                {"id": raw, "role": "user", "contentType": "text", "text": "old"}
            ).encode()
            digest = hashlib.sha256(body).hexdigest()
            db.execute("INSERT INTO content VALUES(?,?)", (digest, body))
            db.execute(
                "INSERT INTO messages VALUES('old',8,?,'m00003',3,?,8)", (raw, digest)
            )
            self.assertEqual(convert(), original_data)
            extra = dict(
                entries[2],
                id="old",
                parentId="4",
                message=dict(entries[2]["message"], content="old"),
            )
            path.write_text(original + "\n" + json.dumps(extra))
            with self.assertRaisesRegex(migrate.Skip, "多个位置.*b3/m00003"):
                convert()
            db.execute("DELETE FROM messages WHERE seq=8")
            path.write_text(original.replace(json.dumps("保留原文"), '"changed"'))
            with self.assertRaisesRegex(migrate.Skip, "退役.*不符.*b3/m00003"):
                convert()
            duplicate = dict(entries[2], id="extra", parentId="4")
            path.write_text(original + "\n" + json.dumps(duplicate))
            with self.assertRaisesRegex(migrate.Skip, "退役.*重复.*b3/m00003"):
                convert()
            path.write_text(original)
            db.execute("INSERT INTO dead_refs VALUES('old',3)")
            with self.assertRaisesRegex(migrate.Skip, "失效"):
                convert()
            db.execute("DELETE FROM dead_refs WHERE ref_num=3")
            db.execute(
                "UPDATE messages SET retired_at=NULL,ref=NULL,ref_num=NULL WHERE seq=3"
            )
            self.assertEqual(convert(), original_data)
            db.execute("DELETE FROM messages WHERE seq=3")
            with self.assertRaisesRegex(migrate.Skip, "缺少消息行.*b3/m00003"):
                convert()
            db.rollback()
        # The first text was journalled last but appears first on the Pi branch.
        db.execute("UPDATE messages SET seq=7 WHERE seq=1")
        db.execute(
            "UPDATE sessions SET tail_json=?",
            ('{"tailSeqs":[7,3,4],"tailFolded":false}',),
        )
        db.execute(
            "INSERT INTO state_fields VALUES('old','lastPassIds',?)",
            ('["1","h_0123456789abcdef","4"]',),
        )
        with self.projector() as project:
            self.assertEqual(
                migrate.convert(db, "old", "native", path, project)["refs"],
                [0, None, 1, 2],
            )
            db.execute(
                "UPDATE state_fields SET value_json=?",
                ('["4","h_0123456789abcdef","1"]',),
            )
            with self.assertRaisesRegex(migrate.Skip, "顺序"):
                migrate.convert(db, "old", "native", path, project)
            db.execute("DELETE FROM state_fields")
            db.execute("UPDATE messages SET retired_at=7 WHERE seq=3")
            db.execute(
                "UPDATE sessions SET tail_json=?",
                ('{"tailSeqs":[7,4],"tailFolded":false}',),
            )
            self.assertEqual(
                migrate.convert(db, "old", "native", path, project), original_data
            )
            db.execute("UPDATE messages SET retired_at=NULL WHERE seq=3")
            db.execute(
                "UPDATE sessions SET tail_json=?",
                ('{"tailSeqs":[7,3,4],"tailFolded":true}',),
            )
            with self.assertRaisesRegex(migrate.Skip, "顺序"):
                migrate.convert(db, "old", "native", path, project)
        db.execute("UPDATE messages SET seq=1 WHERE seq=7")
        db.execute("UPDATE sessions SET tail_json='{}'")
        db.execute("INSERT INTO sessions VALUES('other','pi',10,1,1,'{}','{}','{}')")
        db.commit()
        self.assertIn("活跃块：1/1", run("--dry-run", "--session", "native"))
        run("--session", "native", "unknown", code=1)
        path.write_text(
            original.replace("begin", "private").replace("continue", "changed")
        )
        report = run("--dry-run", "--session", "native", code=2)
        self.assertIn("正文不符 2 条，首个 m00001", report)
        self.assertNotIn("private", report)
        path.write_text(original)
        db.execute("DELETE FROM sessions WHERE session_id='other'")
        db.execute("DELETE FROM refs WHERE ref_num IN (1,3)")
        db.commit()
        self.assertIn("T3 1", run("--dry-run"))
        db.execute("INSERT INTO refs VALUES('old','1','m00005',5)")
        db.commit()
        self.assertIn("账本", run("--dry-run", code=2))
        db.execute("UPDATE sessions SET kstate_json=?", ('{"refLedgerAligned":true}',))
        db.execute("INSERT INTO refs VALUES('old','h_0123456789abcdef','m00006',6)")
        db.commit()
        self.assertIn("T3 1", run("--dry-run", "--session", "native"))
        with migrate.source(source) as old_db, self.projector() as project:
            data = migrate.convert(old_db, "old", "native", path, project)
            self.assertEqual(data["refs"], [None, None, None, 2, 0, 1])
            self.assertEqual(data["blocks"][0]["span"], ["m00006", "m00006"])
            self.assertEqual(data["blocks"][1]["span"], ["b1", "b1"])
        db.execute("DELETE FROM refs WHERE ref_num IN (5,6)")
        db.execute("INSERT INTO messages VALUES('old',5,'other','m00003',3,'old',9)")
        db.commit()
        self.assertIn("账本", run("--dry-run", code=2))
        db.execute("DELETE FROM messages WHERE seq=5")
        db.commit()
        self.assertFalse(target.exists())
        self.assertIn("已写入并回读：1", run())
        self.assertTrue((target / "pi/sessions.redb").is_file())
        self.assertIn("已存在且复核一致：1", run())
        self.assertEqual(path.read_text(), original)
        path.write_text(original.replace('"timestamp": 3', '"timestamp": 8'))
        self.assertIn("不覆盖", run(code=2))
        path.write_text(original.replace('"id": "4"', '"id": "3"'))
        self.assertIn("跳过会话：1", run("--dry-run", code=2))
        path.write_text(original)
        db.execute("DELETE FROM blocks WHERE block_id='b1'")
        db.commit()
        self.assertIn("压缩块缺失", run("--dry-run", code=2))


if __name__ == "__main__":
    unittest.main()
