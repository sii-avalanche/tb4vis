#!/usr/bin/env python3
"""Unit & integration tests for tb4vis server, taxonomy, aggregation, and AvaVis cookie compatibility."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

from aiohttp.test_utils import TestClient, TestServer

import server


class TB4VisTests(unittest.TestCase):
    def test_official_taxonomy_counts(self) -> None:
        tax = server.load_taxonomy()
        self.assertEqual(tax["ref"], "v4.1.0")
        self.assertEqual(len(tax["categories"]), 7)
        self.assertEqual(len(tax["tasks"]), 66)
        counts = {"cpu": 0, "compose": 0, "gpu": 0}
        for t in tax["tasks"].values():
            counts[t["default_route"]] += 1
            self.assertIn(t["category"], tax["categories"])
            self.assertTrue(t["subcategory"])
        self.assertEqual(counts, {"cpu": 52, "compose": 11, "gpu": 3})

    def test_session_sealer_avavis_node_compatibility(self) -> None:
        """Verify Python AES-256-GCM sealing matches Node.js (AvaVis session-seal.ts) byte-for-byte."""
        with tempfile.TemporaryDirectory() as tmp:
            cfg_dir = Path(tmp)
            sealer = server.SessionSealer(cfg_dir)
            payload = {
                "token": "a" * 64,
                "id": "session-123",
                "databaseId": "evaluation",
                "username": "zhouruisheng",
                "password": "s3cr3t!value",
                "expires": int((time.time() + 3600) * 1000),
            }
            sealed_py = sealer.seal(payload)
            opened_py = sealer.open(sealed_py)
            self.assertEqual(opened_py, payload)

            # Decrypt with Node.js using exact AvaVisualizer session-seal.ts logic, and re-seal in Node to open in Python!
            node_script = r"""
const crypto = require('crypto');
const fs = require('fs');
const key = Buffer.from(fs.readFileSync(process.argv[1], 'utf8').trim(), 'hex');
const sealed = process.argv[2];
const raw = Buffer.from(sealed, 'base64url');
const decipher = crypto.createDecipheriv('aes-256-gcm', key, raw.subarray(0, 12));
decipher.setAuthTag(raw.subarray(12, 28));
const plain = Buffer.concat([decipher.update(raw.subarray(28)), decipher.final()]).toString('utf8');
const obj = JSON.parse(plain);
obj.username = 'node-verified';
const iv = crypto.randomBytes(12);
const cipher = crypto.createCipheriv('aes-256-gcm', key, iv);
const body = Buffer.concat([cipher.update(JSON.stringify(obj), 'utf8'), cipher.final()]);
const reSealed = Buffer.concat([iv, cipher.getAuthTag(), body]).toString('base64url');
console.log(JSON.stringify({ plain: JSON.parse(plain), reSealed }));
"""
            out = subprocess.check_output(
                ["node", "-e", node_script, str(cfg_dir / "session-secret"), sealed_py],
                text=True,
            )
            res = json.loads(out)
            self.assertEqual(res["plain"]["username"], "zhouruisheng")
            self.assertEqual(res["plain"]["password"], "s3cr3t!value")
            opened_from_node = sealer.open(res["reSealed"])
            self.assertIsNotNone(opened_from_node)
            self.assertEqual(opened_from_node["username"], "node-verified")

    def test_three_route_merge_and_whitelist_and_pinned(self) -> None:
        tax = server.load_taxonomy()
        cfg = server.AppConfig(
            host="127.0.0.1",
            port=8788,
            config_dir=Path(tempfile.mkdtemp()),
            databases={"eval": server.DatabaseDefinition("eval", "Eval", "postgresql://127.0.0.1:5432/db")},
            default_database_id="eval",
            avavis_base_url="http://127.0.0.1:3000",
            refresh_interval_sec=45,
            finished_ttl_sec=600,
            passcode=None,
            allow_insecure_http=False,
            public_origin=None,
            trust_proxy=False,
            mock_mode=False,
            pinned_models=[
                {"id": "pin1", "label": "Pinned Combo", "cpuRunId": "101", "composeRunId": "102", "gpuRunId": "203"}
            ],
            default_collection_version=3,
            default_owner=None,
        )
        agg = server.BoardAggregator(cfg, tax)
        now = datetime.now(timezone.utc)
        run_rows = [
            # Standard 3 routes for model-a (t=1.0)
            {"id": "101", "owner": "alice", "model": "model-a", "run": "r1", "model_step": None, "collection": "terminal_bench_4_1_image", "collection_version": 3, "temperature": "1.0", "status": "finished", "score": 0.5, "size": 52, "samples": 52, "trials": 3, "successful_rollouts": 156, "errors": 0, "created_at": now, "updated_at": now},
            {"id": "102", "owner": "alice", "model": "model-a", "run": "r1", "model_step": None, "collection": "terminal_bench_4_1_compose", "collection_version": 3, "temperature": "1.0", "status": "finished", "score": 1.0, "size": 11, "samples": 11, "trials": 3, "successful_rollouts": 33, "errors": 0, "created_at": now, "updated_at": now},
            {"id": "103", "owner": "alice", "model": "model-a", "run": "r1", "model_step": None, "collection": "terminal_bench_4_1_gpu", "collection_version": 3, "temperature": "1.0", "status": "finished", "score": 0.0, "size": 3, "samples": 3, "trials": 3, "successful_rollouts": 9, "errors": 0, "created_at": now, "updated_at": now},
            # Separate GPU rerun (id=203) bound via pinnedModels
            {"id": "203", "owner": "alice", "model": "model-a", "run": "r1_gpu_rerun", "model_step": None, "collection": "terminal_bench_4_1_gpu", "collection_version": 3, "temperature": "1.0", "status": "finished", "score": 1.0, "size": 3, "samples": 3, "trials": 3, "successful_rollouts": 9, "errors": 0, "created_at": now, "updated_at": now},
            # Non-standard collections that MUST be ignored even if passed
            {"id": "999", "owner": "alice", "model": "model-a", "run": "r1", "model_step": None, "collection": "terminal_bench_4_1.combined_v3_opensandbox", "collection_version": 3, "temperature": "1.0", "status": "finished", "score": 0.99, "size": 66, "samples": 66, "trials": 3, "successful_rollouts": 198, "errors": 0, "created_at": now, "updated_at": now},
        ]
        rollout_cache = {
            "101": server.RunRolloutCacheEntry((), time.time(), True, {
                "atrx-vep-crispr": {"task_id": "atrx-vep-crispr", "query_id": "terminal_bench_4_1:atrx-vep-crispr", "collection": "terminal_bench_4_1_image", "route": "cpu", "passed": 2, "valid": 3, "errors": 0, "total": 3, "pass_rate": 2 / 3}
            }),
            "102": server.RunRolloutCacheEntry((), time.time(), True, {
                "nextjs-performance": {"task_id": "nextjs-performance", "query_id": "terminal_bench_4_1:nextjs-performance", "collection": "terminal_bench_4_1_compose", "route": "compose", "passed": 3, "valid": 3, "errors": 0, "total": 3, "pass_rate": 1.0}
            }),
            "103": server.RunRolloutCacheEntry((), time.time(), True, {
                "jax-speedrun-gpu": {"task_id": "jax-speedrun-gpu", "query_id": "terminal_bench_4_1:jax-speedrun-gpu", "trace_trial_id": 0, "collection": "terminal_bench_4_1_gpu", "route": "gpu", "passed": 0, "valid": 3, "errors": 0, "total": 3, "pass_rate": 0.0}
            }),
            "203": server.RunRolloutCacheEntry((), time.time(), True, {
                "jax-speedrun-gpu": {"task_id": "jax-speedrun-gpu", "query_id": "tb4-1119:jax-speedrun-gpu", "trace_trial_id": 1, "collection": "terminal_bench_4_1_gpu", "route": "gpu", "passed": 3, "valid": 3, "errors": 0, "total": 3, "pass_rate": 1.0}
            }),
        }
        self.assertEqual(server.normalize_task_id("terminal_bench_4_1:atrx-vep-crispr"), "atrx-vep-crispr")
        self.assertEqual(server.normalize_task_id("tb4-1119:jax-speedrun-gpu"), "jax-speedrun-gpu")
        payload = agg._assemble_board_payload("eval", run_rows, rollout_cache, 4)
        self.assertEqual(payload["tasks"]["atrx-vep-crispr"]["query_id"], "terminal_bench_4_1:atrx-vep-crispr")
        # 1 pinned + 2 auto groups (r1, r1_gpu_rerun); combined_v3_opensandbox excluded!
        self.assertEqual(len(payload["evaluations"]), 3)
        pinned = payload["evaluations"][0]
        self.assertTrue(pinned["pinned"])
        self.assertEqual(pinned["routes"]["gpu"]["run_id"], "203")
        self.assertEqual(pinned["cells"]["jax-speedrun-gpu"]["query_id"], "tb4-1119:jax-speedrun-gpu")
        self.assertEqual(pinned["cells"]["jax-speedrun-gpu"]["trace_trial_id"], 1)
        # Weighted score for pinned: (0.5*52 + 1.0*11 + 1.0*3) / 66 = 40/66
        self.assertAlmostEqual(pinned["overall"]["weighted_score"], 40.0 / 66.0, places=5)

        r1 = next(e for e in payload["evaluations"] if not e["pinned"] and e["run"] == "r1")
        self.assertEqual(r1["cells"]["jax-speedrun-gpu"]["query_id"], "terminal_bench_4_1:jax-speedrun-gpu")
        self.assertEqual(r1["cells"]["jax-speedrun-gpu"]["trace_trial_id"], 0)
        # Weighted score for r1: (0.5*52 + 1.0*11 + 0.0*3) / 66 = 37/66
        self.assertAlmostEqual(r1["overall"]["weighted_score"], 37.0 / 66.0, places=5)
        self.assertEqual(r1["overall"]["passed"], 5)
        self.assertEqual(r1["overall"]["valid"], 9)

    def test_http_end_to_end_mock_and_passcode(self) -> None:
        async def run_async() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                cfg = server.AppConfig(
                    host="127.0.0.1",
                    port=0,
                    config_dir=Path(tmp),
                    databases={"mock": server.DatabaseDefinition("mock", "Mock", "postgresql://127.0.0.1:5432/mock")},
                    default_database_id="mock",
                    avavis_base_url="http://127.0.0.1:3000",
                    refresh_interval_sec=45,
                    finished_ttl_sec=600,
                    passcode="secret-tb41",
                    allow_insecure_http=True,
                    public_origin=None,
                    trust_proxy=False,
                    mock_mode=True,
                    pinned_models=[],
                    default_collection_version=3,
                    default_owner=None,
                )
                app = server.create_web_app(cfg)
                async with TestClient(TestServer(app)) as client:
                    origin = f"http://{client.host}:{client.port}"

                    # 1. Index & health
                    r = await client.get("/")
                    self.assertEqual(r.status, 200)
                    html = await r.text()
                    self.assertIn("Terminal-Bench 4.1", html)

                    r = await client.get("/health")
                    self.assertEqual(r.status, 200)
                    self.assertTrue((await r.json())["ok"])

                    # 2. Unauthenticated board must return 401
                    r = await client.get("/api/board")
                    self.assertEqual(r.status, 401)

                    # 3. Wrong passcode rejected
                    r = await client.post(
                        "/api/auth/login",
                        json={"mode": "passcode", "databaseId": "mock", "passcode": "wrong"},
                        headers={"Origin": origin},
                    )
                    self.assertEqual(r.status, 401)

                    # 4. Cross-origin POST rejected
                    r = await client.post(
                        "/api/auth/login",
                        json={"mode": "passcode", "databaseId": "mock", "passcode": "secret-tb41"},
                        headers={"Origin": "https://evil.example"},
                    )
                    self.assertEqual(r.status, 403)

                    # 5. Valid passcode login sets HttpOnly cookie & unlocks /api/board
                    r = await client.post(
                        "/api/auth/login",
                        json={"mode": "passcode", "databaseId": "mock", "passcode": "secret-tb41"},
                        headers={"Origin": origin},
                    )
                    self.assertEqual(r.status, 200)
                    self.assertTrue((await r.json())["ok"])

                    r = await client.get("/api/board")
                    self.assertEqual(r.status, 200)
                    board = await r.json()
                    self.assertEqual(len(board["tasks"]), 66)
                    self.assertEqual([rt["task_count"] for rt in board["routes"]], [52, 11, 3])
                    self.assertEqual(len(board["evaluations"]), 5)

                    # 6. Manual refresh works
                    r = await client.post("/api/refresh", headers={"Origin": origin})
                    self.assertEqual(r.status, 200)

                    # 7. Logout revokes session
                    r = await client.post("/api/auth/logout", headers={"Origin": origin})
                    self.assertEqual(r.status, 200)
                    r = await client.get("/api/board")
                    self.assertEqual(r.status, 401)

        asyncio.run(run_async())


if __name__ == "__main__":
    unittest.main(verbosity=2)
