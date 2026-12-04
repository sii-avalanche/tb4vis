#!/usr/bin/env python3
"""tb4vis — Lightweight Terminal-Bench 4.1 Dashboard Server.

Features:
  - Read-only PostgreSQL aggregation for the 3 standard TB 4.1 collections:
      * terminal_bench_4_1_image   -> cpu     (52 tasks)
      * terminal_bench_4_1_compose -> compose (11 tasks)
      * terminal_bench_4_1_gpu     -> gpu     (3 tasks)
  - Automatic merging of the 3 routes per (model, run, model_step, collection_version)
    plus optional manual pinned columns in config.json.
  - Cold/hot incremental rollout cache with background periodic refresh.
  - AvaVisualizer-compatible authentication & AES-256-GCM sealed login cookies
    (enables same-origin SSO with AvaVis when sharing AVAVIS_CONFIG_DIR), plus
    optional simple shared passcode protection (TB4VIS_PASSCODE).
  - Deep links from every cell / route directly into AvaVisualizer task traces.
"""
from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import random
import re
import secrets
import time
from typing import Any
from urllib.parse import parse_qsl, quote, unquote, urlencode, urlsplit, urlunsplit
import uuid

from aiohttp import web
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
import psycopg
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool


logging.basicConfig(
    level=os.environ.get("TB4VIS_LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [tb4vis] %(message)s",
)
log = logging.getLogger("tb4vis")

ROOT_DIR = Path(__file__).resolve().parent
INDEX_HTML_PATH = ROOT_DIR / "index.html"
TAXONOMY_PATH = ROOT_DIR / "taxonomy.json"
CONFIG_PATH = ROOT_DIR / "config.json"

STANDARD_COLLECTIONS: dict[str, str] = {
    "terminal_bench_4_1_image": "cpu",
    "terminal_bench_4_1_compose": "compose",
    "terminal_bench_4_1_gpu": "gpu",
}
ROUTE_ORDER = ("cpu", "compose", "gpu")
ROUTE_META = {
    "cpu": {"key": "cpu", "label": "CPU", "collection": "terminal_bench_4_1_image", "expected_size": 52, "subcategorized": True},
    "compose": {"key": "compose", "label": "Compose", "collection": "terminal_bench_4_1_compose", "expected_size": 11, "subcategorized": True},
    "gpu": {"key": "gpu", "label": "GPU", "collection": "terminal_bench_4_1_gpu", "expected_size": 3, "subcategorized": False},
}
LOGIN_MAX_AGE_SECONDS = 30 * 24 * 60 * 60
DB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")


# ---------------------------------------------------------------------------
# Environment & Configuration Loading
# ---------------------------------------------------------------------------

def load_dotenv(path: Path) -> None:
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        if key and key not in os.environ:
            os.environ[key] = value


def load_json_file(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception as exc:
        log.warning("Failed to read JSON file %s: %s", path.name, exc)
        return {}


@dataclass(frozen=True)
class DatabaseDefinition:
    id: str
    label: str
    postgres: str  # sanitized base DSN (may hold host/port/db/ssl params)
    service_postgres: str | None = None  # optional DSN with embedded credentials for passcode/service polling

    def public_source(self) -> str:
        parsed = urlsplit(self.postgres)
        host = parsed.hostname or ""
        port = f":{parsed.port}" if parsed.port else ""
        return f"{parsed.scheme}://{host}{port}{parsed.path}"


@dataclass
class AppConfig:
    host: str
    port: int
    config_dir: Path
    databases: dict[str, DatabaseDefinition]
    default_database_id: str
    avavis_base_url: str
    refresh_interval_sec: int
    finished_ttl_sec: int
    passcode: str | None
    allow_insecure_http: bool
    public_origin: str | None
    trust_proxy: bool
    mock_mode: bool
    pinned_models: list[dict[str, Any]]
    default_collection_version: int | None
    default_owner: str | None


def strip_dsn_credentials(dsn: str) -> str:
    parsed = urlsplit(dsn)
    host = parsed.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    netloc = f"{host}:{parsed.port}" if parsed.port else host
    qs = [(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True) if k not in ("user", "password")]
    return urlunsplit((parsed.scheme, netloc, parsed.path, urlencode(qs), ""))


def has_dsn_credentials(dsn: str) -> bool:
    parsed = urlsplit(dsn)
    return bool(parsed.username and parsed.password)


def build_readonly_dsn(base_dsn: str, username: str | None = None, password: str | None = None) -> str:
    parsed = urlsplit(base_dsn)
    if parsed.scheme not in ("postgres", "postgresql"):
        raise ValueError("Invalid PostgreSQL DSN scheme")
    eff_user = username if username is not None else (unquote(parsed.username) if parsed.username else None)
    eff_pass = password if password is not None else (unquote(parsed.password) if parsed.password else None)
    host = parsed.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    hostport = f"{host}:{parsed.port}" if parsed.port else host
    if eff_user is not None:
        auth = f"{quote(eff_user, safe='')}:{quote(eff_pass or '', safe='')}@"
        netloc = auth + hostport
    else:
        netloc = hostport

    qs = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if k not in ("user", "password", "options", "application_name", "connect_timeout")
    ]
    qs.append((
        "options",
        "-c default_transaction_read_only=on -c statement_timeout=15000 -c lock_timeout=5000 -c search_path=public -c jit=off",
    ))
    qs.append(("application_name", "tb4vis"))
    qs.append(("connect_timeout", "10"))
    # libpq expects %20 for spaces rather than '+'
    query = urlencode(qs).replace("+", "%20")
    return urlunsplit((parsed.scheme, netloc, parsed.path, query, ""))


def resolve_config_dir(local_cfg: dict[str, Any]) -> Path:
    env_dir = os.environ.get("AVAVIS_CONFIG_DIR") or os.environ.get("TB4VIS_CONFIG_DIR") or local_cfg.get("avavisConfigDir")
    if env_dir:
        return Path(env_dir).expanduser().resolve()
    candidates = [
        ROOT_DIR / "config",
        Path("/root/AvaVisualizer/config"),
    ]
    for c in candidates:
        if (c / "databases.json").is_file():
            return c
    return ROOT_DIR / "config"


def load_app_config() -> AppConfig:
    load_dotenv(ROOT_DIR / ".env")
    local_cfg = load_json_file(CONFIG_PATH)
    config_dir = resolve_config_dir(local_cfg)

    db_json = load_json_file(config_dir / "databases.json")
    auth_json = load_json_file(config_dir / "auth.json")
    databases: dict[str, DatabaseDefinition] = {}
    default_db_id: str | None = db_json.get("defaultDatabase") or local_cfg.get("defaultDatabase")

    raw_dbs = db_json.get("databases") or local_cfg.get("databases") or []
    service_url_env = (os.environ.get("TB4VIS_SERVICE_POSTGRES_URL") or "").strip() or None
    direct_url_env = (
        os.environ.get("TB4VIS_POSTGRES_URL")
        or os.environ.get("POSTGRES")
        or os.environ.get("DATABASE_URL")
        or ""
    ).strip() or None

    for item in raw_dbs:
        if not isinstance(item, dict):
            continue
        db_id = str(item.get("id") or "").strip()
        label = str(item.get("label") or db_id).strip()
        dsn = str(item.get("postgres") or "").strip()
        if not db_id or not DB_ID_RE.match(db_id) or not dsn:
            continue
        svc_dsn = item.get("servicePostgres") or (dsn if has_dsn_credentials(dsn) else None)
        databases[db_id] = DatabaseDefinition(
            id=db_id,
            label=label,
            postgres=strip_dsn_credentials(dsn),
            service_postgres=svc_dsn,
        )

    if direct_url_env and (not databases or os.environ.get("TB4VIS_POSTGRES_URL")):
        parsed_direct = urlsplit(direct_url_env)
        inferred_db_name = parsed_direct.path.lstrip("/").split("/")[0]
        fallback_id = inferred_db_name if (inferred_db_name and DB_ID_RE.match(inferred_db_name)) else "default"
        db_id = (os.environ.get("TB4VIS_DB_ID") or fallback_id).strip()
        label = (os.environ.get("TB4VIS_DB_LABEL") or inferred_db_name or "Evaluation").strip()
        svc_dsn = service_url_env or (direct_url_env if has_dsn_credentials(direct_url_env) else None)
        databases[db_id] = DatabaseDefinition(
            id=db_id,
            label=label,
            postgres=strip_dsn_credentials(direct_url_env),
            service_postgres=svc_dsn,
        )
        default_db_id = default_db_id or db_id

    if service_url_env and databases:
        target_id = default_db_id if default_db_id in databases else next(iter(databases))
        cur = databases[target_id]
        databases[target_id] = DatabaseDefinition(
            id=cur.id,
            label=cur.label,
            postgres=cur.postgres,
            service_postgres=service_url_env,
        )

    mock_mode = os.environ.get("TB4VIS_MOCK", "0") == "1"
    if not databases:
        if mock_mode:
            databases["mock"] = DatabaseDefinition(
                id="mock",
                label="TB 4.1 Mock Demo",
                postgres="postgresql://127.0.0.1:5432/mock",
                service_postgres=None,
            )
            default_db_id = "mock"
        else:
            log.warning("No database configured in %s/databases.json or TB4VIS_POSTGRES_URL.", config_dir)
            databases["default"] = DatabaseDefinition(
                id="default",
                label="Unconfigured (set databases.json or TB4VIS_POSTGRES_URL)",
                postgres="postgresql://127.0.0.1:5432/avacore",
                service_postgres=None,
            )
            default_db_id = "default"

    if not default_db_id or default_db_id not in databases:
        default_db_id = next(iter(databases))

    allow_insecure_env = os.environ.get("TB4VIS_ALLOW_INSECURE_HTTP") or os.environ.get("AVAVIS_ALLOW_INSECURE_HTTP")
    if allow_insecure_env is not None:
        allow_insecure_http = allow_insecure_env == "1"
    else:
        allow_insecure_http = bool(auth_json.get("allowInsecureHttp", False) or local_cfg.get("allowInsecureHttp", False))

    public_origin = (
        os.environ.get("TB4VIS_PUBLIC_ORIGIN")
        or os.environ.get("AVAVIS_PUBLIC_ORIGIN")
        or local_cfg.get("publicOrigin")
        or None
    )
    if public_origin:
        public_origin = public_origin.rstrip("/")

    trust_proxy = (
        os.environ.get("TB4VIS_TRUST_PROXY") == "1"
        or os.environ.get("AVAVIS_TRUST_PROXY") == "1"
        or bool(local_cfg.get("trustProxy", False))
    )

    avavis_base_url = (
        os.environ.get("AVAVIS_BASE_URL")
        or local_cfg.get("avavisBaseUrl")
        or "http://118.196.152.186:8702"
    ).rstrip("/")

    passcode = (os.environ.get("TB4VIS_PASSCODE") or local_cfg.get("passcode") or "").strip() or None
    default_ver_raw = os.environ.get("TB4VIS_DEFAULT_COLLECTION_VERSION") or local_cfg.get("defaultCollectionVersion")
    default_collection_version = int(default_ver_raw) if default_ver_raw not in (None, "") else 3
    default_owner = (os.environ.get("TB4VIS_DEFAULT_OWNER") or local_cfg.get("defaultOwner") or "").strip() or None

    return AppConfig(
        host=os.environ.get("TB4VIS_HOST", "127.0.0.1"),
        port=int(os.environ.get("TB4VIS_PORT", "8788")),
        config_dir=config_dir,
        databases=databases,
        default_database_id=default_db_id,
        avavis_base_url=avavis_base_url,
        refresh_interval_sec=max(10, int(os.environ.get("TB4VIS_REFRESH_INTERVAL", str(local_cfg.get("refreshIntervalSec", 45))))),
        finished_ttl_sec=max(60, int(os.environ.get("TB4VIS_FINISHED_TTL", str(local_cfg.get("finishedTtlSec", 600))))),
        passcode=passcode,
        allow_insecure_http=allow_insecure_http,
        public_origin=public_origin,
        trust_proxy=trust_proxy,
        mock_mode=mock_mode,
        pinned_models=list(local_cfg.get("pinnedModels") or []),
        default_collection_version=default_collection_version,
        default_owner=default_owner,
    )


# ---------------------------------------------------------------------------
# AvaVisualizer-Compatible AES-256-GCM Cookie Sealing & Auth Policy
# ---------------------------------------------------------------------------

class SessionSealer:
    """Byte-for-byte compatible with AvaVisualizer's src/server/session-seal.ts."""

    def __init__(self, config_dir: Path) -> None:
        self.config_dir = config_dir
        self._key: bytes | None = None

    def _get_key(self) -> bytes:
        if self._key is not None:
            return self._key
        self.config_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        secret_path = self.config_dir / "session-secret"
        if not secret_path.exists():
            fd = os.open(secret_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                os.write(fd, secrets.token_hex(32).encode("ascii"))
            finally:
                os.close(fd)
        raw_hex = secret_path.read_text(encoding="utf-8").strip()
        key = bytes.fromhex(raw_hex)
        if len(key) != 32:
            raise ValueError("session-secret must hold 32 hex-encoded bytes")
        self._key = key
        return key

    def seal(self, payload: dict[str, Any]) -> str:
        iv = secrets.token_bytes(12)
        aes = AESGCM(self._get_key())
        # cryptography AESGCM.encrypt returns ciphertext || 16-byte tag
        ct_and_tag = aes.encrypt(iv, json.dumps(payload, separators=(",", ":")).encode("utf-8"), None)
        ct, tag = ct_and_tag[:-16], ct_and_tag[-16:]
        # Match AvaVis layout: iv (12) || tag (16) || ciphertext
        blob = iv + tag + ct
        return base64.urlsafe_b64encode(blob).rstrip(b"=").decode("ascii")

    def open(self, sealed: str | None) -> dict[str, Any] | None:
        if not sealed or len(sealed) > 8192:
            return None
        try:
            pad = "=" * ((4 - len(sealed) % 4) % 4)
            raw = base64.urlsafe_b64decode(sealed + pad)
            if len(raw) < 29:
                return None
            iv, tag, ct = raw[:12], raw[12:28], raw[28:]
            aes = AESGCM(self._get_key())
            plain = aes.decrypt(iv, ct + tag, None)
            data = json.loads(plain.decode("utf-8"))
            if not isinstance(data, dict):
                return None
            expires = data.get("expires")
            if not isinstance(expires, (int, float)) or expires <= time.time() * 1000:
                return None
            return data
        except Exception:
            return None


@dataclass(frozen=True)
class AuthPolicy:
    origin: str
    secure: bool
    credentials_allowed: bool
    insecure_transport: bool
    session_cookie: str
    login_cookie: str


def compute_auth_policy(request: web.Request, cfg: AppConfig) -> AuthPolicy:
    scheme = request.scheme
    host = request.host
    actual_origin = f"{scheme}://{host}"
    expected_origin = cfg.public_origin or actual_origin
    expected_scheme = urlsplit(expected_origin).scheme
    actual_hostname = (urlsplit(actual_origin).hostname or "").lower()

    direct_tls = scheme == "https" and actual_origin == expected_origin
    forwarded_proto = (request.headers.get("X-Forwarded-Proto") or "").split(",")[0].strip().lower()
    proxy_tls = cfg.trust_proxy and bool(cfg.public_origin) and forwarded_proto == "https"
    secure = expected_scheme == "https" and (direct_tls or proxy_tls)

    is_loopback = actual_hostname in ("localhost", "127.0.0.1", "::1")
    local_dev = os.environ.get("NODE_ENV") != "production" and scheme == "http" and actual_origin == expected_origin and is_loopback
    insecure_http = cfg.allow_insecure_http and scheme == "http" and actual_origin == expected_origin

    return AuthPolicy(
        origin=expected_origin,
        secure=secure,
        credentials_allowed=secure or local_dev or insecure_http,
        insecure_transport=(not secure) and (local_dev or insecure_http),
        session_cookie="__Host-avavis-session" if secure else "avavis-session-http",
        login_cookie="__Host-avavis-login" if secure else "avavis-login-http",
    )


def require_same_origin(request: web.Request, policy: AuthPolicy) -> None:
    origin = request.headers.get("Origin")
    if origin != policy.origin or request.headers.get("Sec-Fetch-Site") == "cross-site":
        raise web.HTTPForbidden(text=json.dumps({"error": "Cross-origin request rejected."}), content_type="application/json")


class LoginLimiter:
    def __init__(self) -> None:
        self._accounts: dict[str, tuple[int, float]] = {}
        self._global_count = 0
        self._global_expires = 0.0

    def attempt(self, key: str) -> None:
        now = time.monotonic()
        expired = [k for k, (_, exp) in self._accounts.items() if exp <= now]
        for k in expired:
            del self._accounts[k]
        if self._global_expires <= now:
            self._global_count = 0
            self._global_expires = now + 60.0
        self._global_count += 1
        if self._global_count > 60:
            raise web.HTTPTooManyRequests(
                text=json.dumps({"error": "Too many sign-in attempts. Try again later."}),
                content_type="application/json",
            )
        count, exp = self._accounts.get(key, (0, now + 600.0))
        count += 1
        self._accounts[key] = (count, exp)
        if count > 10:
            raise web.HTTPTooManyRequests(
                text=json.dumps({"error": "Too many sign-in attempts for this account. Try again in 10 minutes."}),
                content_type="application/json",
            )


@dataclass
class UserSession:
    token: str
    session_id: str
    auth_kind: str  # "postgres" | "passcode" | "mock"
    database_id: str
    username: str
    password: str | None = None
    pools: dict[str, AsyncConnectionPool] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)

    def public_dict(self) -> dict[str, Any]:
        return {
            "id": self.session_id,
            "authKind": self.auth_kind,
            "databaseId": self.database_id,
            "username": self.username,
        }


class SessionStore:
    def __init__(self, max_sessions: int = 100) -> None:
        self._sessions: dict[str, UserSession] = {}
        self._max_sessions = max_sessions

    @staticmethod
    def _hash(token: str) -> str:
        return hashlib.sha256(token.encode("ascii")).hexdigest()

    def get(self, token: str | None) -> UserSession | None:
        if not token or not re.fullmatch(r"[a-f0-9]{64}", token):
            return None
        return self._sessions.get(self._hash(token))

    async def put(self, session: UserSession) -> None:
        if len(self._sessions) >= self._max_sessions:
            oldest_key = next(iter(self._sessions))
            await self._remove_key(oldest_key)
        self._sessions[self._hash(session.token)] = session

    async def revoke(self, token: str | None) -> None:
        if not token:
            return
        await self._remove_key(self._hash(token))

    async def close_all(self) -> None:
        for key in list(self._sessions.keys()):
            await self._remove_key(key)

    async def _remove_key(self, key: str) -> None:
        sess = self._sessions.pop(key, None)
        if not sess:
            return
        sess.password = None
        for pool in list(sess.pools.values()):
            try:
                await pool.close()
            except Exception:
                pass
        sess.pools.clear()

    def any_postgres_session(self, database_id: str) -> UserSession | None:
        for sess in self._sessions.values():
            if sess.auth_kind == "postgres" and sess.database_id == database_id and database_id in sess.pools:
                return sess
        return None


# ---------------------------------------------------------------------------
# Official Taxonomy Registry
# ---------------------------------------------------------------------------

def load_taxonomy() -> dict[str, Any]:
    if not TAXONOMY_PATH.is_file():
        return {"source": "builtin", "ref": "", "commit": "", "category_order": [], "categories": {}, "tasks": {}}
    return json.loads(TAXONOMY_PATH.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Database Queries & Cold/Hot Rollout Cache
# ---------------------------------------------------------------------------

RUNS_QUERY = """
SELECT
    id::text AS id,
    owner,
    model,
    run,
    model_step,
    collection,
    collection_version,
    sampling_params->>'temperature' AS temperature,
    status,
    score,
    size,
    samples,
    trials,
    successful_rollouts,
    errors,
    created_at,
    updated_at
FROM all_runs_view
WHERE collection IN (
    'terminal_bench_4_1_image',
    'terminal_bench_4_1_compose',
    'terminal_bench_4_1_gpu'
)
ORDER BY updated_at DESC NULLS LAST, id DESC
"""

ROLLOUTS_QUERY = """
SELECT
    s.run_id::text AS run_id,
    i.query_id AS task_id,
    i.collection AS collection,
    coalesce(min(s.trial_id) FILTER (WHERE s.trial_id = 1), min(s.trial_id)) AS trace_trial_id,
    count(*) FILTER (WHERE s.error IS NULL AND (s.reward).score IS NOT NULL)::int AS valid_trials,
    count(*) FILTER (WHERE s.error IS NULL AND (s.reward).score IS NULL)::int AS running_trials,
    count(*) FILTER (WHERE s.error IS NOT NULL)::int AS error_trials,
    count(*)::int AS total_trials,
    count(*) FILTER (WHERE s.error IS NULL AND (s.reward).score >= 1.0)::int AS passed_trials,
    avg((s.reward).score) FILTER (WHERE s.error IS NULL) AS pass_rate,
    sum((s.reward).score) FILTER (WHERE s.error IS NULL) AS score_sum
FROM rollouts s
JOIN instances i ON i.id = s.instance_id
WHERE s.run_id = ANY(%s::bigint[])
GROUP BY s.run_id, i.query_id, i.collection
"""


def iso_or_none(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat()
    return str(value)


def to_float_or_none(value: Any) -> float | None:
    if value is None:
        return None
    try:
        f = float(value)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def to_int(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def normalize_task_id(raw_query_id: str) -> str:
    """Match namespaced Terminal-Bench query IDs to the official task slug."""
    text = str(raw_query_id).strip()
    if ":" in text:
        prefix, rest = text.split(":", 1)
        if prefix.startswith(("terminal_bench", "tb4-")) and rest:
            return rest
    return text


def run_fingerprint(row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        row.get("status"),
        iso_or_none(row.get("updated_at")),
        to_int(row.get("successful_rollouts")),
        to_int(row.get("errors")),
        to_int(row.get("samples")),
        round(to_float_or_none(row.get("score")) or 0.0, 6),
    )


@dataclass
class RunRolloutCacheEntry:
    fingerprint: tuple[Any, ...]
    fetched_at: float
    is_finished: bool
    # task_id -> cell dict
    tasks: dict[str, dict[str, Any]]


@dataclass
class DatabaseSnapshot:
    database_id: str
    fetched_at: float
    duration_ms: int
    payload: dict[str, Any]
    stale_warning: str | None = None


class BoardAggregator:
    """Maintains cold/hot rollout cache and builds the TB 4.1 dashboard snapshot."""

    def __init__(self, cfg: AppConfig, taxonomy: dict[str, Any]) -> None:
        self.cfg = cfg
        self.taxonomy = taxonomy
        # database_id -> run_id -> RunRolloutCacheEntry
        self._rollout_cache: dict[str, dict[str, RunRolloutCacheEntry]] = {}
        # database_id -> DatabaseSnapshot
        self._snapshots: dict[str, DatabaseSnapshot] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._last_manual_refresh: dict[str, float] = {}

    def _lock_for(self, database_id: str) -> asyncio.Lock:
        lock = self._locks.get(database_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[database_id] = lock
        return lock

    def get_cached_snapshot(self, database_id: str) -> DatabaseSnapshot | None:
        return self._snapshots.get(database_id)

    async def refresh_database(
        self,
        database_id: str,
        pool: AsyncConnectionPool | None,
        *,
        force_rollouts: bool = False,
    ) -> DatabaseSnapshot:
        async with self._lock_for(database_id):
            started = time.perf_counter()
            if self.cfg.mock_mode and database_id == "mock":
                payload = self._build_mock_payload(database_id)
                snap = DatabaseSnapshot(
                    database_id=database_id,
                    fetched_at=time.time(),
                    duration_ms=int((time.perf_counter() - started) * 1000),
                    payload=payload,
                )
                self._snapshots[database_id] = snap
                return snap

            if pool is None:
                raise RuntimeError("No active PostgreSQL connection pool for this database.")

            try:
                async with pool.connection() as conn:
                    async with conn.cursor(row_factory=dict_row) as cur:
                        await cur.execute(RUNS_QUERY)
                        run_rows = await cur.fetchall()

                    db_cache = self._rollout_cache.setdefault(database_id, {})
                    now = time.time()
                    stale_run_ids: list[int] = []
                    run_by_id: dict[str, dict[str, Any]] = {}

                    for r in run_rows:
                        rid = str(r["id"])
                        run_by_id[rid] = r
                        fp = run_fingerprint(r)
                        cached = db_cache.get(rid)
                        is_fin = (r.get("status") in ("finished", "failed"))
                        if (
                            force_rollouts
                            or cached is None
                            or cached.fingerprint != fp
                            or (not is_fin)
                            or (now - cached.fetched_at > self.cfg.finished_ttl_sec)
                        ):
                            stale_run_ids.append(int(rid))

                    # Remove cached runs that no longer exist in all_runs_view
                    for rid in list(db_cache.keys()):
                        if rid not in run_by_id:
                            del db_cache[rid]

                    if stale_run_ids:
                        async with conn.cursor(row_factory=dict_row) as cur:
                            await cur.execute(ROLLOUTS_QUERY, (stale_run_ids,))
                            rollout_rows = await cur.fetchall()

                        grouped: dict[str, dict[str, dict[str, Any]]] = {str(rid): {} for rid in stale_run_ids}
                        for row in rollout_rows:
                            rid = str(row["run_id"])
                            raw_qid = str(row["task_id"])
                            tid = normalize_task_id(raw_qid)
                            valid = to_int(row["valid_trials"])
                            running = to_int(row.get("running_trials"))
                            errors = to_int(row["error_trials"])
                            total = to_int(row["total_trials"])
                            passed = to_int(row["passed_trials"])
                            rate = to_float_or_none(row["pass_rate"])
                            if rate is None and valid > 0:
                                rate = passed / valid
                            grouped.setdefault(rid, {})[tid] = {
                                "task_id": tid,
                                "query_id": raw_qid,
                                "trace_trial_id": row["trace_trial_id"],
                                "collection": row["collection"],
                                "route": STANDARD_COLLECTIONS.get(row["collection"], "cpu"),
                                "passed": passed,
                                "valid": valid,
                                "running": running,
                                "errors": errors,
                                "total": total,
                                "pass_rate": round(rate, 6) if rate is not None else None,
                            }

                        for rid_int in stale_run_ids:
                            rid = str(rid_int)
                            r = run_by_id[rid]
                            db_cache[rid] = RunRolloutCacheEntry(
                                fingerprint=run_fingerprint(r),
                                fetched_at=now,
                                is_finished=(r.get("status") in ("finished", "failed")),
                                tasks=grouped.get(rid, {}),
                            )

                payload = self._assemble_board_payload(database_id, run_rows, db_cache, len(stale_run_ids))
                duration_ms = int((time.perf_counter() - started) * 1000)
                snap = DatabaseSnapshot(
                    database_id=database_id,
                    fetched_at=time.time(),
                    duration_ms=duration_ms,
                    payload=payload,
                    stale_warning=None,
                )
                self._snapshots[database_id] = snap
                log.info(
                    "Refreshed db=%s: %d runs, %d evaluations, %d rollout-queries in %dms",
                    database_id,
                    len(run_rows),
                    len(payload["evaluations"]),
                    len(stale_run_ids),
                    duration_ms,
                )
                return snap
            except Exception as exc:
                log.warning("Refresh failed for db=%s: %s", database_id, type(exc).__name__)
                prev = self._snapshots.get(database_id)
                if prev is not None:
                    prev.stale_warning = "Latest database refresh failed; showing last cached snapshot."
                    return prev
                raise

    def _assemble_board_payload(
        self,
        database_id: str,
        run_rows: list[dict[str, Any]],
        rollout_cache: dict[str, RunRolloutCacheEntry],
        refreshed_runs: int,
    ) -> dict[str, Any]:
        # 1. Build canonical task catalog (starts from official TB 4.1.0 66 tasks, enriched by observed DB tasks)
        tax_tasks: dict[str, dict[str, Any]] = self.taxonomy.get("tasks", {})
        tax_cats: dict[str, dict[str, Any]] = self.taxonomy.get("categories", {})
        cat_order: list[str] = list(self.taxonomy.get("category_order", []))

        tasks_map: dict[str, dict[str, Any]] = {}
        for tid, meta in tax_tasks.items():
            cat_slug = meta.get("category") or "uncategorized"
            cat_label = meta.get("category_label") or tax_cats.get(cat_slug, {}).get("label") or "Uncategorized"
            tasks_map[tid] = {
                "task_id": tid,
                "query_id": f"terminal_bench_4_1:{tid}",
                "route": meta.get("default_route", "cpu"),
                "category": cat_slug,
                "category_label": cat_label,
                "subcategory": meta.get("subcategory") or "",
                "tags": list(meta.get("tags") or []),
                "in_official_taxonomy": True,
                "route_from_db": False,
            }

        # Reconcile routes & exact DB query_id with actual DB runs.collection (DB route wins when observed)
        for cache_entry in rollout_cache.values():
            for tid, cell in cache_entry.tasks.items():
                db_route = cell.get("route", "cpu")
                raw_qid = cell.get("query_id") or tid
                if tid in tasks_map:
                    tasks_map[tid]["route"] = db_route
                    tasks_map[tid]["query_id"] = raw_qid
                    tasks_map[tid]["route_from_db"] = True
                else:
                    tasks_map[tid] = {
                        "task_id": tid,
                        "query_id": raw_qid,
                        "route": db_route,
                        "category": "uncategorized",
                        "category_label": "Uncategorized",
                        "subcategory": "",
                        "tags": [],
                        "in_official_taxonomy": False,
                        "route_from_db": True,
                    }

        # 2. Index runs by id and group standard runs by (model, run, model_step, collection_version)
        run_by_id: dict[str, dict[str, Any]] = {}
        groups: dict[tuple[Any, ...], dict[str, Any]] = {}

        for r in run_rows:
            rid = str(r["id"])
            route = STANDARD_COLLECTIONS.get(str(r["collection"]))
            if not route:
                continue
            header = {
                "run_id": rid,
                "route": route,
                "collection": str(r["collection"]),
                "collection_version": to_int(r.get("collection_version"), 0) if r.get("collection_version") is not None else None,
                "owner": r.get("owner") or "",
                "model": r.get("model") or "",
                "run": r.get("run") or "",
                "model_step": to_int(r["model_step"]) if r.get("model_step") is not None else None,
                "temperature": str(r["temperature"]) if r.get("temperature") is not None else None,
                "status": r.get("status") or "unknown",
                "score": to_float_or_none(r.get("score")),
                "size": to_int(r.get("size")),
                "samples": to_int(r.get("samples")),
                "trials": to_int(r.get("trials")),
                "successful_rollouts": to_int(r.get("successful_rollouts")),
                "errors": to_int(r.get("errors")),
                "created_at": iso_or_none(r.get("created_at")),
                "updated_at": iso_or_none(r.get("updated_at")),
            }
            run_by_id[rid] = header

            gkey = (header["model"], header["run"], header["model_step"], header["collection_version"])
            # Guard against rare cross-owner collision on identical tuple
            if gkey in groups and route in groups[gkey]["routes"]:
                gkey = (*gkey, header["owner"], rid)

            if gkey not in groups:
                groups[gkey] = {
                    "model": header["model"],
                    "run": header["run"],
                    "model_step": header["model_step"],
                    "collection_version": header["collection_version"],
                    "owner": header["owner"],
                    "temperature": header["temperature"],
                    "routes": {},
                    "pinned": False,
                    "label": None,
                }
            grp = groups[gkey]
            grp["routes"][route] = header
            if not grp["temperature"] and header["temperature"]:
                grp["temperature"] = header["temperature"]
            if not grp["owner"] and header["owner"]:
                grp["owner"] = header["owner"]

        # 3. Materialize evaluation columns (pinned first, then auto-grouped)
        evaluations: list[dict[str, Any]] = []
        for idx, pin in enumerate(self.cfg.pinned_models):
            if not isinstance(pin, dict):
                continue
            pin_routes: dict[str, dict[str, Any]] = {}
            for rkey, field_name in (("cpu", "cpuRunId"), ("compose", "composeRunId"), ("gpu", "gpuRunId")):
                rid = str(pin.get(field_name) or "").strip()
                if rid and rid in run_by_id:
                    pin_routes[rkey] = run_by_id[rid]
            if not pin_routes:
                continue
            first_hdr = next(iter(pin_routes.values()))
            eval_id = str(pin.get("id") or f"pinned:{idx}")
            evaluations.append(
                self._build_evaluation_column(
                    eval_id=eval_id,
                    label=str(pin.get("label") or first_hdr["model"]),
                    model=str(pin.get("model") or first_hdr["model"]),
                    run=str(pin.get("run") or first_hdr["run"]),
                    model_step=first_hdr["model_step"],
                    collection_version=first_hdr["collection_version"],
                    owner=str(pin.get("owner") or first_hdr["owner"]),
                    temperature=str(pin.get("temperature") or first_hdr["temperature"] or "") or None,
                    routes=pin_routes,
                    rollout_cache=rollout_cache,
                    tasks_map=tasks_map,
                    pinned=True,
                )
            )

        for grp in groups.values():
            eval_id = hashlib.sha1(
                json.dumps(
                    [grp["model"], grp["run"], grp["model_step"], grp["collection_version"], sorted(r["run_id"] for r in grp["routes"].values())],
                    sort_keys=True,
                ).encode("utf-8")
            ).hexdigest()[:12]
            evaluations.append(
                self._build_evaluation_column(
                    eval_id=eval_id,
                    label=None,
                    model=grp["model"],
                    run=grp["run"],
                    model_step=grp["model_step"],
                    collection_version=grp["collection_version"],
                    owner=grp["owner"],
                    temperature=grp["temperature"],
                    routes=grp["routes"],
                    rollout_cache=rollout_cache,
                    tasks_map=tasks_map,
                    pinned=False,
                )
            )

        # Sort evaluations: pinned first, then chronological order (earliest -> latest)
        evaluations.sort(
            key=lambda e: (
                0 if e["pinned"] else 1,
                datetime.fromisoformat(e["created_at"]).timestamp() if e.get("created_at") else float("inf"),
                e["model"],
                e["run"],
            )
        )

        # 4. Build route -> category -> tasks tree order
        def category_sort_key(slug: str) -> tuple[int, str]:
            if slug == "uncategorized":
                return (9999, slug)
            try:
                return (cat_order.index(slug), slug)
            except ValueError:
                return (5000, slug)

        route_trees: list[dict[str, Any]] = []
        for rkey in ROUTE_ORDER:
            rmeta = ROUTE_META[rkey]
            rtasks = sorted(
                (t for t in tasks_map.values() if t["route"] == rkey),
                key=lambda t: (category_sort_key(t["category"]), t["subcategory"].lower(), t["task_id"]),
            )
            cats_grouped: dict[str, list[dict[str, Any]]] = {}
            for t in rtasks:
                cats_grouped.setdefault(t["category"], []).append(t)

            categories_out = []
            for cslug in sorted(cats_grouped.keys(), key=category_sort_key):
                cmeta = tax_cats.get(cslug, {})
                categories_out.append({
                    "slug": cslug,
                    "label": cmeta.get("label") or ("Uncategorized" if cslug == "uncategorized" else cslug.title()),
                    "description": cmeta.get("description") or "",
                    "task_ids": [t["task_id"] for t in cats_grouped[cslug]],
                })

            route_trees.append({
                "key": rkey,
                "label": rmeta["label"],
                "collection": rmeta["collection"],
                "expected_size": rmeta["expected_size"],
                "subcategorized": rmeta["subcategorized"],
                "task_count": len(rtasks),
                "categories": categories_out,
                "task_ids": [t["task_id"] for t in rtasks],
            })

        owners = sorted({e["owner"] for e in evaluations if e["owner"]})
        versions = sorted({e["collection_version"] for e in evaluations if e["collection_version"] is not None}, reverse=True)
        temperatures = sorted({e["temperature"] for e in evaluations if e["temperature"] is not None})

        return {
            "database_id": database_id,
            "fetched_at": datetime.now(timezone.utc).isoformat(),
            "next_refresh_sec": self.cfg.refresh_interval_sec,
            "refreshed_runs": refreshed_runs,
            "avavis_base_url": self.cfg.avavis_base_url,
            "defaults": {
                "collection_version": self.cfg.default_collection_version,
                "owner": self.cfg.default_owner,
            },
            "taxonomy_meta": {
                "source": self.taxonomy.get("source", ""),
                "ref": self.taxonomy.get("ref", ""),
                "commit": (self.taxonomy.get("commit") or "")[:12],
                "total_tasks": len(tasks_map),
            },
            "filters": {
                "owners": owners,
                "collection_versions": versions,
                "temperatures": temperatures,
            },
            "routes": route_trees,
            "tasks": tasks_map,
            "evaluations": evaluations,
        }

    def _build_evaluation_column(
        self,
        *,
        eval_id: str,
        label: str | None,
        model: str,
        run: str,
        model_step: int | None,
        collection_version: int | None,
        owner: str,
        temperature: str | None,
        routes: dict[str, dict[str, Any]],
        rollout_cache: dict[str, RunRolloutCacheEntry],
        tasks_map: dict[str, dict[str, Any]],
        pinned: bool,
    ) -> dict[str, Any]:
        # Combine task cells from each of the 3 routes
        task_cells: dict[str, dict[str, Any]] = {}
        route_summaries: dict[str, dict[str, Any]] = {}

        weighted_score_num = 0.0
        weighted_samples = 0
        total_scored_rollouts = 0
        total_expected_rollouts = 0
        total_errors = 0
        statuses: list[str] = []
        updated_times: list[str] = []
        created_times: list[str] = []

        for rkey in ROUTE_ORDER:
            hdr = routes.get(rkey)
            if not hdr:
                route_summaries[rkey] = {
                    "present": False,
                    "run_id": None,
                    "status": "missing",
                    "score": None,
                    "passed": 0,
                    "valid": 0,
                    "errors": 0,
                    "covered_tasks": 0,
                    "expected_tasks": ROUTE_META[rkey]["expected_size"],
                    "trials": 0,
                }
                continue

            rid = hdr["run_id"]
            statuses.append(hdr["status"])
            if hdr["updated_at"]:
                updated_times.append(hdr["updated_at"])
            if hdr["created_at"]:
                created_times.append(hdr["created_at"])

            if hdr["score"] is not None and hdr["samples"] > 0:
                weighted_score_num += hdr["score"] * hdr["samples"]
                weighted_samples += hdr["samples"]
            total_scored_rollouts += hdr["successful_rollouts"]
            total_expected_rollouts += hdr["size"] * hdr["trials"]
            total_errors += hdr["errors"]

            cached_entry = rollout_cache.get(rid)
            r_cells = cached_entry.tasks if cached_entry else {}
            r_passed = 0
            r_valid = 0
            r_running = 0
            r_errors = 0
            r_covered = 0
            r_rates: list[float] = []

            for tid, cell in r_cells.items():
                r_passed += cell["passed"]
                r_valid += cell["valid"]
                r_running += cell.get("running", 0)
                r_errors += cell["errors"]
                if cell["pass_rate"] is not None:
                    r_rates.append(cell["pass_rate"])
                    r_covered += 1
                task_cells[tid] = {
                    "run_id": rid,
                    "query_id": cell.get("query_id") or tid,
                    "trace_trial_id": cell.get("trace_trial_id"),
                    "route": rkey,
                    "passed": cell["passed"],
                    "valid": cell["valid"],
                    "running": cell.get("running", 0),
                    "errors": cell["errors"],
                    "pass_rate": cell["pass_rate"],
                }

            macro_rate = (sum(r_rates) / len(r_rates)) if r_rates else hdr["score"]
            route_summaries[rkey] = {
                "present": True,
                "run_id": rid,
                "status": hdr["status"],
                "score": round(macro_rate, 6) if macro_rate is not None else None,
                "run_header_score": round(hdr["score"], 6) if hdr["score"] is not None else None,
                "passed": r_passed,
                "valid": r_valid,
                "running": r_running,
                "errors": r_errors if r_cells else hdr["errors"],
                "covered_tasks": r_covered,
                "expected_tasks": hdr["size"] or ROUTE_META[rkey]["expected_size"],
                "trials": hdr["trials"],
                "samples": hdr["samples"],
                "updated_at": hdr["updated_at"],
            }

        # Overall aggregated metrics (both AvaCore weighted formula & task-cell totals)
        all_rates = [c["pass_rate"] for c in task_cells.values() if c["pass_rate"] is not None]
        all_passed = sum(c["passed"] for c in task_cells.values())
        all_valid = sum(c["valid"] for c in task_cells.values())
        all_running = sum(c.get("running", 0) for c in task_cells.values())
        all_errors = sum(c["errors"] for c in task_cells.values())

        weighted_avg = (weighted_score_num / weighted_samples) if weighted_samples > 0 else None
        macro_avg = (sum(all_rates) / len(all_rates)) if all_rates else weighted_avg

        if any(s == "running" for s in statuses):
            agg_status = "running"
        elif any(s == "failed" for s in statuses):
            agg_status = "failed"
        elif statuses and all(s == "finished" for s in statuses) and len(routes) == 3:
            agg_status = "finished"
        elif statuses and all(s == "finished" for s in statuses):
            agg_status = "partial"
        else:
            agg_status = statuses[0] if statuses else "unknown"

        display_label = label or model
        if not label and model_step is not None:
            display_label = f"{model} (step {model_step})"

        return {
            "id": eval_id,
            "pinned": pinned,
            "label": display_label,
            "model": model,
            "run": run,
            "model_step": model_step,
            "collection_version": collection_version,
            "owner": owner,
            "temperature": temperature,
            "status": agg_status,
            "route_count": len(routes),
            "updated_at": max(updated_times) if updated_times else None,
            "created_at": min(created_times) if created_times else None,
            "overall": {
                "weighted_score": round(weighted_avg, 6) if weighted_avg is not None else None,
                "macro_score": round(macro_avg, 6) if macro_avg is not None else None,
                "passed": all_passed,
                "valid": all_valid,
                "running": all_running,
                "errors": all_errors or total_errors,
                "scored_rollouts": total_scored_rollouts,
                "expected_rollouts": total_expected_rollouts,
                "covered_tasks": len(all_rates),
                "total_tasks": len(tasks_map),
            },
            "routes": route_summaries,
            "cells": task_cells,
        }

    def _build_mock_payload(self, database_id: str) -> dict[str, Any]:
        """Deterministic synthetic TB 4.1 data for local UI testing (TB4VIS_MOCK=1)."""
        rng = random.Random(4100)
        tax_tasks = self.taxonomy.get("tasks", {})
        models = [
            ("claude-opus-4-5", "tb41_t1.0_official", None, 3, "alice", "1.0", "finished", 0.62),
            ("gpt-5.2-codex", "tb41_t1.0_official", None, 3, "alice", "1.0", "finished", 0.58),
            ("sii-agent-v4", "1129_2stage_sii_5ep_512k_t1.0", 4000, 3, "zhouruisheng", "1.0", "finished", 0.54),
            ("sii-agent-v4", "1129_2stage_sii_5ep_512k_t0.7", 4000, 3, "zhouruisheng", "0.7", "running", 0.57),
            ("sii-agent-v4", "1129_2stage_sii_5ep_512k_t1.0", 2000, 3, "gaoyufei", "1.0", "finished", 0.44),
        ]

        run_rows: list[dict[str, Any]] = []
        fake_cache: dict[str, RunRolloutCacheEntry] = {}
        rid_counter = 90001
        now = datetime.now(timezone.utc)

        for model, run, step, ver, owner, temp, status, base_p in models:
            for rkey in ROUTE_ORDER:
                rid = str(rid_counter)
                rid_counter += 1
                col = ROUTE_META[rkey]["collection"]
                rtasks = [tid for tid, m in tax_tasks.items() if m.get("default_route", "cpu") == rkey]
                if status == "running" and rkey == "gpu":
                    # Simulate GPU route not started yet on a running eval
                    continue

                cells: dict[str, dict[str, Any]] = {}
                scores: list[float] = []
                total_passed = 0
                total_errors = 0
                for idx, tid in enumerate(sorted(rtasks)):
                    if status == "running" and rkey == "compose" and idx >= 7:
                        continue
                    p = min(0.95, max(0.05, base_p + (0.08 if rkey == "cpu" else -0.05) + rng.uniform(-0.35, 0.35)))
                    err = 1 if rng.random() < 0.04 else 0
                    valid = 3 - err
                    passed = sum(1 for _ in range(valid) if rng.random() < p)
                    rate = (passed / valid) if valid > 0 else None
                    if rate is not None:
                        scores.append(rate)
                    total_passed += passed
                    total_errors += err
                    cells[tid] = {
                        "task_id": tid,
                        "query_id": f"terminal_bench_4_1:{tid}",
                        "trace_trial_id": 1,
                        "collection": col,
                        "route": rkey,
                        "passed": passed,
                        "valid": valid,
                        "errors": err,
                        "total": 3,
                        "pass_rate": round(rate, 6) if rate is not None else None,
                    }

                avg_sc = (sum(scores) / len(scores)) if scores else 0.0
                row = {
                    "id": rid,
                    "owner": owner,
                    "model": model,
                    "run": run,
                    "model_step": step,
                    "collection": col,
                    "collection_version": ver,
                    "temperature": temp,
                    "status": "running" if (status == "running" and rkey == "compose") else "finished",
                    "score": avg_sc,
                    "size": len(rtasks),
                    "samples": len(scores),
                    "trials": 3,
                    "successful_rollouts": sum(c["valid"] for c in cells.values()),
                    "errors": total_errors,
                    "created_at": now,
                    "updated_at": now,
                }
                run_rows.append(row)
                fake_cache[rid] = RunRolloutCacheEntry(
                    fingerprint=run_fingerprint(row),
                    fetched_at=time.time(),
                    is_finished=(row["status"] == "finished"),
                    tasks=cells,
                )

        return self._assemble_board_payload(database_id, run_rows, fake_cache, len(run_rows))


# ---------------------------------------------------------------------------
# Web Application & Handlers
# ---------------------------------------------------------------------------

class TB4VisApp:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.taxonomy = load_taxonomy()
        self.sealer = SessionSealer(cfg.config_dir)
        self.sessions = SessionStore(max_sessions=100)
        self.limiter = LoginLimiter()
        self.aggregator = BoardAggregator(cfg, self.taxonomy)
        self.service_pools: dict[str, AsyncConnectionPool] = {}
        self._bg_task: asyncio.Task[None] | None = None

    async def startup(self, app: web.Application) -> None:
        # Initialize optional read-only service pools for background polling
        for db_id, db_def in self.cfg.databases.items():
            if db_def.service_postgres and not self.cfg.mock_mode:
                try:
                    dsn = build_readonly_dsn(db_def.service_postgres)
                    pool = AsyncConnectionPool(
                        conninfo=dsn,
                        min_size=0,
                        max_size=3,
                        open=False,
                        timeout=10.0,
                    )
                    await pool.open()
                    self.service_pools[db_id] = pool
                    log.info("Opened service read-only pool for database=%s", db_id)
                except Exception as exc:
                    log.warning("Could not open service pool for database=%s: %s", db_id, type(exc).__name__)

        self._bg_task = asyncio.create_task(self._background_refresh_loop())

    async def shutdown(self, app: web.Application) -> None:
        if self._bg_task:
            self._bg_task.cancel()
            try:
                await self._bg_task
            except asyncio.CancelledError:
                pass
        await self.sessions.close_all()
        for pool in self.service_pools.values():
            try:
                await pool.close()
            except Exception:
                pass
        self.service_pools.clear()

    async def _background_refresh_loop(self) -> None:
        # Initial warm-up for service pools / mock mode
        await asyncio.sleep(0.5)
        while True:
            try:
                for db_id in self.cfg.databases:
                    pool = self._select_background_pool(db_id)
                    if pool is not None or (self.cfg.mock_mode and db_id == "mock"):
                        try:
                            await self.aggregator.refresh_database(db_id, pool)
                        except Exception:
                            pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("Background refresh loop error: %s", exc)
            await asyncio.sleep(self.cfg.refresh_interval_sec)

    def _select_background_pool(self, database_id: str) -> AsyncConnectionPool | None:
        if database_id in self.service_pools:
            return self.service_pools[database_id]
        sess = self.sessions.any_postgres_session(database_id)
        if sess:
            return sess.pools.get(database_id)
        return None

    async def _create_user_pool(self, db_def: DatabaseDefinition, username: str, password: str) -> AsyncConnectionPool:
        dsn = build_readonly_dsn(db_def.postgres, username, password)
        pool = AsyncConnectionPool(conninfo=dsn, min_size=1, max_size=2, open=False, timeout=10.0)
        await pool.open()
        return pool

    async def _ensure_session_pool(self, sess: UserSession, database_id: str) -> AsyncConnectionPool | None:
        if self.cfg.mock_mode and database_id == "mock":
            return None
        if sess.auth_kind == "passcode":
            pool = self.service_pools.get(database_id)
            if pool is None:
                raise web.HTTPServiceUnavailable(
                    text=json.dumps({"error": "Database service credentials are not configured for passcode mode."}),
                    content_type="application/json",
                )
            return pool

        if database_id in sess.pools:
            return sess.pools[database_id]

        if sess.auth_kind != "postgres" or not sess.password:
            return None

        target_def = self.cfg.databases.get(database_id)
        primary_def = self.cfg.databases.get(sess.database_id)
        if not target_def or not primary_def:
            return None

        orig = urlsplit(primary_def.postgres)
        tgt = urlsplit(target_def.postgres)
        if orig.hostname != tgt.hostname or (orig.port or 5432) != (tgt.port or 5432):
            raise web.HTTPUnauthorized(
                text=json.dumps({"error": "This database is on a different PostgreSQL server. Please sign in again."}),
                content_type="application/json",
            )
        pool = await self._create_user_pool(target_def, sess.username, sess.password)
        sess.pools[database_id] = pool
        return pool

    async def _resolve_session(self, request: web.Request, policy: AuthPolicy) -> UserSession | None:
        if not policy.credentials_allowed:
            return None
        token = request.cookies.get(policy.session_cookie)
        existing = self.sessions.get(token)
        if existing:
            return existing

        # Restore AvaVis-compatible sealed login cookie across restarts or same-origin SSO!
        sealed = self.sealer.open(request.cookies.get(policy.login_cookie))
        if not sealed or sealed.get("token") != token:
            return None

        db_id = str(sealed.get("databaseId") or "")
        if db_id not in self.cfg.databases:
            return None

        auth_kind = str(sealed.get("authKind") or "postgres")
        username = str(sealed.get("username") or "")
        password = sealed.get("password")
        sid = str(sealed.get("id") or uuid.uuid4())

        if auth_kind == "passcode":
            if not self.cfg.passcode:
                return None
            sess = UserSession(
                token=token,
                session_id=sid,
                auth_kind="passcode",
                database_id=db_id,
                username=username or "viewer",
            )
            await self.sessions.put(sess)
            return sess

        if auth_kind == "mock" and self.cfg.mock_mode:
            sess = UserSession(token=token, session_id=sid, auth_kind="mock", database_id=db_id, username=username or "demo")
            await self.sessions.put(sess)
            return sess

        if not username or not isinstance(password, str):
            return None

        try:
            db_def = self.cfg.databases[db_id]
            pool = await self._create_user_pool(db_def, username, password)
            async with pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute("SELECT current_user, session_user")
                    row = await cur.fetchone()
                    if not row or row[0] != username or row[1] != username:
                        await pool.close()
                        return None
            sess = UserSession(
                token=token,
                session_id=sid,
                auth_kind="postgres",
                database_id=db_id,
                username=username,
                password=password,
                pools={db_id: pool},
            )
            await self.sessions.put(sess)
            return sess
        except Exception:
            return None

    def _private_headers(self) -> dict[str, str]:
        return {
            "Cache-Control": "private, no-store",
            "Vary": "Cookie",
            "X-Content-Type-Options": "nosniff",
            "X-Frame-Options": "DENY",
        }

    def _set_auth_cookies(self, resp: web.StreamResponse, policy: AuthPolicy, token: str, sealed_payload: dict[str, Any]) -> None:
        cookie_kwargs = dict(
            httponly=True,
            secure=policy.secure,
            samesite="Lax",
            path="/",
            max_age=LOGIN_MAX_AGE_SECONDS,
        )
        resp.set_cookie(policy.session_cookie, token, **cookie_kwargs)
        sealed = self.sealer.seal(sealed_payload)
        if len(sealed) <= 3800:
            resp.set_cookie(policy.login_cookie, sealed, **cookie_kwargs)

    def _clear_auth_cookies(self, resp: web.StreamResponse, policy: AuthPolicy) -> None:
        for name in (policy.session_cookie, policy.login_cookie):
            resp.set_cookie(
                name,
                "",
                httponly=True,
                secure=policy.secure,
                samesite="Lax",
                path="/",
                max_age=0,
            )

    # ---- HTTP Handlers ----

    async def handle_index(self, request: web.Request) -> web.Response:
        if not INDEX_HTML_PATH.is_file():
            return web.Response(status=500, text="index.html is missing.")
        return web.Response(
            text=INDEX_HTML_PATH.read_text(encoding="utf-8"),
            content_type="text/html",
            charset="utf-8",
            headers=self._private_headers(),
        )

    async def handle_health(self, request: web.Request) -> web.Response:
        snaps = {
            db_id: {
                "cached": db_id in self.aggregator._snapshots,
                "fetched_at": (
                    datetime.fromtimestamp(self.aggregator._snapshots[db_id].fetched_at, tz=timezone.utc).isoformat()
                    if db_id in self.aggregator._snapshots
                    else None
                ),
                "duration_ms": (
                    self.aggregator._snapshots[db_id].duration_ms
                    if db_id in self.aggregator._snapshots
                    else None
                ),
                "stale_warning": (
                    self.aggregator._snapshots[db_id].stale_warning
                    if db_id in self.aggregator._snapshots
                    else None
                ),
            }
            for db_id in self.cfg.databases
        }
        return web.json_response({"ok": True, "mock": self.cfg.mock_mode, "databases": snaps})

    async def handle_auth_context(self, request: web.Request) -> web.Response:
        policy = compute_auth_policy(request, self.cfg)
        sess = await self._resolve_session(request, policy)
        req_db = request.query.get("db") or self.cfg.default_database_id
        selected = self.cfg.databases.get(req_db)
        passcode_enabled = bool(self.cfg.passcode) and (
            self.cfg.mock_mode or bool(selected and selected.service_postgres) or any(d.service_postgres for d in self.cfg.databases.values())
        )
        return web.json_response(
            {
                "session": sess.public_dict() if sess else None,
                "credentialsAllowed": policy.credentials_allowed,
                "insecureTransport": policy.insecure_transport,
                "passcodeEnabled": passcode_enabled,
                "mockMode": self.cfg.mock_mode,
                "avavisBaseUrl": self.cfg.avavis_base_url,
                "databases": {
                    "defaultDatabaseId": self.cfg.default_database_id,
                    "options": [{"id": d.id, "label": d.label, "source": d.public_source()} for d in self.cfg.databases.values()],
                    "selected": (
                        {"id": selected.id, "label": selected.label, "source": selected.public_source()}
                        if selected
                        else None
                    ),
                },
            },
            headers=self._private_headers(),
        )

    async def handle_login(self, request: web.Request) -> web.Response:
        policy = compute_auth_policy(request, self.cfg)
        if not policy.credentials_allowed:
            return web.json_response(
                {"ok": False, "error": "HTTPS is required before entering credentials."},
                status=403,
                headers=self._private_headers(),
            )
        require_same_origin(request, policy)
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"ok": False, "error": "Invalid JSON body."}, status=400, headers=self._private_headers())

        mode = str(body.get("mode") or "postgres").strip()
        db_id = str(body.get("databaseId") or self.cfg.default_database_id).strip()
        if db_id not in self.cfg.databases:
            return web.json_response({"ok": False, "error": f"Unknown database: {db_id}"}, status=400, headers=self._private_headers())
        db_def = self.cfg.databases[db_id]

        # Mode A: Mock Demo
        if self.cfg.mock_mode and mode in ("mock", "postgres", "passcode"):
            if self.cfg.passcode and mode == "passcode":
                given = str(body.get("passcode") or "")
                if not hmac.compare_digest(given, self.cfg.passcode):
                    return web.json_response({"ok": False, "rejected": True, "error": "Invalid passcode."}, status=401, headers=self._private_headers())
            token = secrets.token_hex(32)
            sid = str(uuid.uuid4())
            username = str(body.get("username") or "demo").strip() or "demo"
            sess = UserSession(token=token, session_id=sid, auth_kind="mock", database_id=db_id, username=username)
            await self.sessions.revoke(request.cookies.get(policy.session_cookie))
            await self.sessions.put(sess)
            resp = web.json_response({"ok": True, "session": sess.public_dict()}, headers=self._private_headers())
            self._set_auth_cookies(
                resp,
                policy,
                token,
                {
                    "token": token,
                    "id": sid,
                    "authKind": "mock",
                    "databaseId": db_id,
                    "username": username,
                    "expires": int((time.time() + LOGIN_MAX_AGE_SECONDS) * 1000),
                },
            )
            return resp

        # Mode B: Simple Shared Passcode (backed by read-only service pool)
        if mode == "passcode":
            if not self.cfg.passcode:
                return web.json_response({"ok": False, "error": "Passcode login is not enabled."}, status=400, headers=self._private_headers())
            self.limiter.attempt(f"passcode:{db_id}")
            given = str(body.get("passcode") or "")
            if not hmac.compare_digest(given, self.cfg.passcode):
                return web.json_response({"ok": False, "rejected": True, "error": "Invalid passcode."}, status=401, headers=self._private_headers())
            if db_id not in self.service_pools:
                return web.json_response(
                    {"ok": False, "error": "No service database connection configured for this database. Sign in with your PostgreSQL account instead."},
                    status=503,
                    headers=self._private_headers(),
                )
            token = secrets.token_hex(32)
            sid = str(uuid.uuid4())
            sess = UserSession(token=token, session_id=sid, auth_kind="passcode", database_id=db_id, username="passcode-viewer")
            await self.sessions.revoke(request.cookies.get(policy.session_cookie))
            await self.sessions.put(sess)
            resp = web.json_response({"ok": True, "session": sess.public_dict()}, headers=self._private_headers())
            self._set_auth_cookies(
                resp,
                policy,
                token,
                {
                    "token": token,
                    "id": sid,
                    "authKind": "passcode",
                    "databaseId": db_id,
                    "username": "passcode-viewer",
                    "expires": int((time.time() + LOGIN_MAX_AGE_SECONDS) * 1000),
                },
            )
            return resp

        # Mode C (Default): AvaVis-compatible PostgreSQL Account Login
        username = str(body.get("username") or "").strip()
        password = str(body.get("password") or "")
        if not username or len(username) > 128 or not password or len(password) > 4096:
            return web.json_response({"ok": False, "error": "Enter your PostgreSQL username and password."}, status=400, headers=self._private_headers())

        self.limiter.attempt(f"{db_id}:{username}")
        pool: AsyncConnectionPool | None = None
        try:
            pool = await self._create_user_pool(db_def, username, password)
            async with pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute("SELECT current_user, session_user")
                    row = await cur.fetchone()
            if not row or row[0] != username or row[1] != username:
                await pool.close()
                return web.json_response(
                    {"ok": False, "rejected": True, "error": "Could not sign in. Check your PostgreSQL credentials."},
                    status=401,
                    headers=self._private_headers(),
                )
        except psycopg.OperationalError as exc:
            if pool:
                await pool.close()
            sqlstate = getattr(exc, "sqlstate", None)
            rejected = sqlstate in ("28P01", "28000") or "authentication failed" in str(exc).lower()
            return web.json_response(
                {"ok": False, "rejected": rejected, "error": "Could not sign in. Check your PostgreSQL credentials and database access."},
                status=401,
                headers=self._private_headers(),
            )
        except Exception:
            if pool:
                await pool.close()
            return web.json_response(
                {"ok": False, "error": "Database connection failed. Please try again."},
                status=502,
                headers=self._private_headers(),
            )

        token = secrets.token_hex(32)
        sid = str(uuid.uuid4())
        sess = UserSession(
            token=token,
            session_id=sid,
            auth_kind="postgres",
            database_id=db_id,
            username=username,
            password=password,
            pools={db_id: pool},
        )
        await self.sessions.revoke(request.cookies.get(policy.session_cookie))
        await self.sessions.put(sess)
        resp = web.json_response({"ok": True, "session": sess.public_dict()}, headers=self._private_headers())
        # Payload fields intentionally match AvaVisualizer's SealedLogin for cross-app SSO!
        self._set_auth_cookies(
            resp,
            policy,
            token,
            {
                "token": token,
                "id": sid,
                "databaseId": db_id,
                "username": username,
                "password": password,
                "expires": int((time.time() + LOGIN_MAX_AGE_SECONDS) * 1000),
            },
        )
        return resp

    async def handle_logout(self, request: web.Request) -> web.Response:
        policy = compute_auth_policy(request, self.cfg)
        require_same_origin(request, policy)
        await self.sessions.revoke(request.cookies.get(policy.session_cookie))
        resp = web.json_response({"ok": True}, headers=self._private_headers())
        self._clear_auth_cookies(resp, policy)
        return resp

    async def handle_board(self, request: web.Request) -> web.Response:
        policy = compute_auth_policy(request, self.cfg)
        sess = await self._resolve_session(request, policy)
        if not sess:
            return web.json_response({"error": "Sign in required."}, status=401, headers=self._private_headers())

        db_id = request.query.get("db") or sess.database_id or self.cfg.default_database_id
        if db_id not in self.cfg.databases:
            return web.json_response({"error": f"Unknown database: {db_id}"}, status=400, headers=self._private_headers())

        snap = self.aggregator.get_cached_snapshot(db_id)
        now = time.time()
        if snap is None or (now - snap.fetched_at > self.cfg.refresh_interval_sec):
            pool = self.service_pools.get(db_id) or await self._ensure_session_pool(sess, db_id)
            try:
                snap = await self.aggregator.refresh_database(db_id, pool)
            except Exception as exc:
                log.warning("Board query failed for db=%s: %s", db_id, type(exc).__name__)
                return web.json_response(
                    {"error": "Could not load TB 4.1 data from PostgreSQL. Check database grants or schema."},
                    status=502,
                    headers=self._private_headers(),
                )

        body = dict(snap.payload)
        body["cache_age_sec"] = round(max(0.0, time.time() - snap.fetched_at), 1)
        body["query_duration_ms"] = snap.duration_ms
        body["stale_warning"] = snap.stale_warning
        return web.json_response(body, headers=self._private_headers())

    async def handle_refresh(self, request: web.Request) -> web.Response:
        policy = compute_auth_policy(request, self.cfg)
        require_same_origin(request, policy)
        sess = await self._resolve_session(request, policy)
        if not sess:
            return web.json_response({"error": "Sign in required."}, status=401, headers=self._private_headers())

        db_id = request.query.get("db") or sess.database_id or self.cfg.default_database_id
        if db_id not in self.cfg.databases:
            return web.json_response({"error": f"Unknown database: {db_id}"}, status=400, headers=self._private_headers())

        now = time.time()
        last = self.aggregator._last_manual_refresh.get(db_id, 0.0)
        if now - last < 5.0 and self.aggregator.get_cached_snapshot(db_id) is not None:
            snap = self.aggregator.get_cached_snapshot(db_id)
            assert snap is not None
            body = dict(snap.payload)
            body["cache_age_sec"] = round(max(0.0, now - snap.fetched_at), 1)
            body["query_duration_ms"] = snap.duration_ms
            body["stale_warning"] = snap.stale_warning
            body["throttled"] = True
            return web.json_response(body, headers=self._private_headers())

        self.aggregator._last_manual_refresh[db_id] = now
        force_all = request.query.get("full") == "1"
        pool = self.service_pools.get(db_id) or await self._ensure_session_pool(sess, db_id)
        try:
            snap = await self.aggregator.refresh_database(db_id, pool, force_rollouts=force_all)
        except Exception:
            return web.json_response(
                {"error": "Database refresh failed. Check connection and retry."},
                status=502,
                headers=self._private_headers(),
            )
        body = dict(snap.payload)
        body["cache_age_sec"] = round(max(0.0, time.time() - snap.fetched_at), 1)
        body["query_duration_ms"] = snap.duration_ms
        body["stale_warning"] = snap.stale_warning
        return web.json_response(body, headers=self._private_headers())


SERVICE_KEY: web.AppKey[TB4VisApp] = web.AppKey("service", TB4VisApp)


def create_web_app(cfg: AppConfig | None = None) -> web.Application:
    cfg = cfg or load_app_config()
    service = TB4VisApp(cfg)
    app = web.Application()
    app[SERVICE_KEY] = service
    app.on_startup.append(service.startup)
    app.on_shutdown.append(service.shutdown)
    app.router.add_get("/", service.handle_index)
    app.router.add_get("/health", service.handle_health)
    app.router.add_get("/api/auth/context", service.handle_auth_context)
    app.router.add_post("/api/auth/login", service.handle_login)
    app.router.add_post("/api/auth/logout", service.handle_logout)
    app.router.add_get("/api/board", service.handle_board)
    app.router.add_post("/api/refresh", service.handle_refresh)
    return app


def main() -> None:
    cfg = load_app_config()
    log.info(
        "Starting tb4vis on http://%s:%d (config_dir=%s, databases=%s, mock=%s, passcode=%s)",
        cfg.host,
        cfg.port,
        cfg.config_dir,
        list(cfg.databases.keys()),
        cfg.mock_mode,
        "enabled" if cfg.passcode else "off",
    )
    web.run_app(create_web_app(cfg), host=cfg.host, port=cfg.port, print=None)


if __name__ == "__main__":
    main()
