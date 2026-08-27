"""Deterministic central routing for logical Hermes agent runs.

The business caller addresses one Hermes API with an agent ID and command ID.
This module owns placement, peer credentials, and the durable central-to-runtime
run mapping. It never falls back when the assigned node is unavailable.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Optional
from urllib.parse import quote, urlsplit, urlunsplit


_SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

DEFAULT_AGENT_PLACEMENTS: dict[str, dict[str, str]] = {
    "backend-java-sr": {"node_id": "contabo", "profile_id": "backend-java-sr"},
    "frontend-validator": {"node_id": "mac-node", "profile_id": "frontend-validator"},
    "e2e-validator": {"node_id": "mac-node", "profile_id": "e2e-validator"},
    "frontend-sr": {"node_id": "mac-node", "profile_id": "frontend-sr"},
    "ui-designer": {"node_id": "mac-node", "profile_id": "ui-designer"},
    "design-director": {"node_id": "mac-node", "profile_id": "design-director"},
    "communication-validator": {
        "node_id": "mac-node",
        "profile_id": "frontend-validator",
        "preset_id": "communication",
    },
    "hermes-developer": {"node_id": "contabo", "profile_id": "hermes-developer"},
}

DEFAULT_PRESETS: dict[str, str] = {
    "communication": (
        "Use the communication-validator preset: review user-facing communication "
        "for correctness, clarity, consistency, and actionable risk."
    )
}


class FederationConfigError(ValueError):
    """Raised for unsafe or malformed federation configuration."""


class IdempotencyConflict(Exception):
    """The same caller/command identity was reused with different input."""


@dataclass(frozen=True)
class Placement:
    agent_id: str
    node_id: str
    profile_id: str
    preset_id: Optional[str] = None


@dataclass(frozen=True)
class Node:
    node_id: str
    kind: str
    base_url: Optional[str] = None
    token_env: Optional[str] = None
    timeout_seconds: float = 30.0

    def token(self) -> Optional[str]:
        return os.getenv(self.token_env, "") if self.token_env else None

    @property
    def event_read_timeout_seconds(self) -> float:
        """Stay beyond the native run SSE 30-second keepalive boundary."""
        return max(65.0, self.timeout_seconds * 2)

    def run_url(self, profile_id: str, suffix: str = "") -> str:
        if not self.base_url:
            raise FederationConfigError(f"Peer node {self.node_id!r} has no base_url")
        profile = quote(profile_id, safe="")
        return f"{self.base_url}/p/{profile}/v1/runs{suffix}"


class FederationRegistry:
    """Immutable, startup-resolved nodes, placements, and presets."""

    def __init__(self, raw: Mapping[str, Any]):
        self.enabled = _as_bool(raw.get("enabled"), False)
        self.local_node_id = _safe_id(raw.get("local_node_id") or "contabo", "local_node_id")
        self.nodes: dict[str, Node] = {
            self.local_node_id: Node(self.local_node_id, "local")
        }
        raw_nodes = raw.get("nodes") or {}
        if not isinstance(raw_nodes, Mapping):
            raise FederationConfigError("federation.nodes must be a mapping")
        for node_id, value in raw_nodes.items():
            node_name = _safe_id(node_id, "node_id")
            if not isinstance(value, Mapping):
                raise FederationConfigError(f"Node {node_name!r} must be a mapping")
            kind = str(value.get("kind") or ("local" if node_name == self.local_node_id else "peer"))
            if kind not in {"local", "peer"}:
                raise FederationConfigError(f"Node {node_name!r} has unsupported kind")
            if node_name == self.local_node_id and kind != "local":
                raise FederationConfigError(
                    f"Configured local_node_id {node_name!r} must remain local"
                )
            if node_name != self.local_node_id and kind == "local":
                raise FederationConfigError(
                    f"Node {node_name!r} cannot be local; {self.local_node_id!r} is the only local node"
                )
            if "token" in value or "api_key" in value:
                raise FederationConfigError(
                    f"Node {node_name!r} embeds a secret; use token_env instead"
                )
            base_url = _normalize_base_url(value.get("base_url")) if kind == "peer" else None
            token_env = value.get("token_env") if kind == "peer" else None
            if kind == "peer" and not token_env:
                raise FederationConfigError(
                    f"Node {node_name!r} requires token_env for peer authentication"
                )
            if token_env is not None:
                token_env = str(token_env).strip()
                if not re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", token_env):
                    raise FederationConfigError(f"Node {node_name!r} has invalid token_env")
            timeout = _bounded_timeout(value.get("timeout_seconds"), 30.0)
            self.nodes[node_name] = Node(node_name, kind, base_url, token_env, timeout)

        placements = {name: dict(value) for name, value in DEFAULT_AGENT_PLACEMENTS.items()}
        configured = raw.get("agents") or raw.get("placements") or {}
        if not isinstance(configured, Mapping):
            raise FederationConfigError("federation.agents must be a mapping")
        for agent_id, value in configured.items():
            agent_name = _safe_id(agent_id, "agent_id")
            if value is None:
                placements.pop(agent_name, None)
                continue
            if not isinstance(value, Mapping):
                raise FederationConfigError(f"Placement {agent_name!r} must be a mapping")
            placements[agent_name] = dict(value)

        self.placements: dict[str, Placement] = {}
        for agent_id, value in placements.items():
            self.placements[agent_id] = Placement(
                agent_id=agent_id,
                node_id=_safe_id(value.get("node_id") or value.get("nodeId"), "node_id"),
                profile_id=_safe_id(
                    value.get("profile_id") or value.get("profileId"), "profile_id"
                ),
                preset_id=(
                    _safe_id(value.get("preset_id") or value.get("presetId"), "preset_id")
                    if value.get("preset_id") or value.get("presetId")
                    else None
                ),
            )

        self.presets = dict(DEFAULT_PRESETS)
        configured_presets = raw.get("presets") or {}
        if not isinstance(configured_presets, Mapping):
            raise FederationConfigError("federation.presets must be a mapping")
        for preset_id, value in configured_presets.items():
            name = _safe_id(preset_id, "preset_id")
            if isinstance(value, Mapping):
                value = value.get("instructions")
            if not isinstance(value, str) or not value.strip():
                raise FederationConfigError(f"Preset {name!r} requires instructions")
            self.presets[name] = value.strip()

    def resolve(self, agent_id: Any) -> Optional[Placement]:
        try:
            key = _safe_id(agent_id, "agentId")
        except FederationConfigError:
            return None
        return self.placements.get(key)

    def node(self, node_id: str) -> Optional[Node]:
        return self.nodes.get(node_id)

    def instructions(self, preset_id: Optional[str]) -> Optional[str]:
        return self.presets.get(preset_id) if preset_id else None


class FederationRunStore:
    """Profile-safe SQLite mapping with transactional idempotency claims."""

    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(path, check_same_thread=False, timeout=10)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS federated_agent_runs (
                run_id TEXT PRIMARY KEY,
                caller_id TEXT NOT NULL,
                command_id TEXT NOT NULL,
                request_digest TEXT NOT NULL,
                agent_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                profile_id TEXT NOT NULL,
                preset_id TEXT,
                remote_run_id TEXT,
                status TEXT NOT NULL,
                failure_class TEXT,
                error TEXT,
                output_json TEXT,
                usage_json TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                UNIQUE(caller_id, command_id)
            )
            """
        )
        existing_columns = {
            row[1] for row in self._conn.execute("PRAGMA table_info(federated_agent_runs)")
        }
        for column in ("output_json", "usage_json"):
            if column not in existing_columns:
                self._conn.execute(
                    f"ALTER TABLE federated_agent_runs ADD COLUMN {column} TEXT"
                )
        self._conn.commit()

    def claim(
        self,
        *,
        caller_id: str,
        command_id: str,
        request_digest: str,
        placement: Placement,
    ) -> tuple[dict[str, Any], bool]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT * FROM federated_agent_runs WHERE caller_id=? AND command_id=?",
                    (caller_id, command_id),
                ).fetchone()
                if row is not None:
                    if row["request_digest"] != request_digest:
                        raise IdempotencyConflict
                    self._conn.commit()
                    return dict(row), False
                now = time.time()
                run_id = f"arun_{uuid.uuid4().hex}"
                self._conn.execute(
                    """
                    INSERT INTO federated_agent_runs (
                        run_id, caller_id, command_id, request_digest, agent_id,
                        node_id, profile_id, preset_id, status, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        run_id,
                        caller_id,
                        command_id,
                        request_digest,
                        placement.agent_id,
                        placement.node_id,
                        placement.profile_id,
                        placement.preset_id,
                        "dispatching",
                        now,
                        now,
                    ),
                )
                self._conn.commit()
                created = self.get(run_id, caller_id=caller_id)
                if created is None:  # pragma: no cover - SQLite invariant guard
                    raise RuntimeError("Federated run claim was not readable after commit")
                return created, True
            except BaseException:
                self._conn.rollback()
                raise

    def get_by_command(self, *, caller_id: str, command_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM federated_agent_runs WHERE caller_id=? AND command_id=?",
                (caller_id, command_id),
            ).fetchone()
            return dict(row) if row is not None else None

    def get(self, run_id: str, *, caller_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM federated_agent_runs WHERE run_id=? AND caller_id=?",
                (run_id, caller_id),
            ).fetchone()
            return dict(row) if row is not None else None

    def update(self, run_id: str, **fields: Any) -> dict[str, Any]:
        allowed = {
            "remote_run_id",
            "status",
            "failure_class",
            "error",
            "output_json",
            "usage_json",
        }
        updates = {key: value for key, value in fields.items() if key in allowed}
        updates["updated_at"] = time.time()
        with self._lock:
            assignments = ", ".join(f"{key}=?" for key in updates)
            self._conn.execute(
                f"UPDATE federated_agent_runs SET {assignments} WHERE run_id=?",
                (*updates.values(), run_id),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM federated_agent_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            if row is None:
                raise KeyError(run_id)
            return dict(row)

    def close(self) -> None:
        with self._lock:
            self._conn.close()


def request_digest(body: Mapping[str, Any], placement: Placement) -> str:
    canonical = {
        "agentId": body.get("agentId"),
        "nodeId": placement.node_id,
        "profileId": placement.profile_id,
        "presetId": placement.preset_id,
        "input": body.get("input"),
        "instructions": body.get("instructions"),
        "metadata": body.get("metadata") or {},
        "sessionId": body.get("sessionId") or body.get("session_id"),
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def validate_caller(value: Any) -> str:
    return _safe_id(value, "X-Hermes-Caller-Id")


def validate_command(value: Any) -> str:
    return _safe_id(value, "commandId")


def runtime_payload(body: Mapping[str, Any], preset_instructions: Optional[str]) -> dict[str, Any]:
    payload: dict[str, Any] = {"input": body.get("input")}
    caller_instructions = body.get("instructions")
    if caller_instructions is not None and not isinstance(caller_instructions, str):
        raise FederationConfigError("instructions must be a string")
    if preset_instructions and caller_instructions:
        payload["instructions"] = f"{preset_instructions}\n\n{caller_instructions}"
    elif preset_instructions or caller_instructions:
        payload["instructions"] = preset_instructions or caller_instructions
    session_id = body.get("sessionId") or body.get("session_id")
    if session_id:
        payload["session_id"] = _safe_id(session_id, "sessionId")
    return payload


def public_run(record: Mapping[str, Any], *, idempotent: bool = False) -> dict[str, Any]:
    status = "queued" if record["status"] in {"dispatching", "started"} else record["status"]
    result = {
        "object": "hermes.agent_run",
        "runId": record["run_id"],
        "agentId": record["agent_id"],
        "commandId": record["command_id"],
        "nodeId": record["node_id"],
        "profileId": record["profile_id"],
        "remoteRunId": record.get("remote_run_id"),
        "presetId": record.get("preset_id"),
        "status": status,
        "createdAt": record["created_at"],
        "updatedAt": record["updated_at"],
        "idempotent": idempotent,
    }
    if record.get("failure_class"):
        result["failureClass"] = record["failure_class"]
    if record.get("error"):
        result["error"] = record["error"]
    for source, target in (("output_json", "output"), ("usage_json", "usage")):
        if record.get(source):
            try:
                result[target] = json.loads(record[source])
            except (TypeError, ValueError):
                pass
    return result


def _safe_id(value: Any, field: str) -> str:
    if not isinstance(value, str) or not _SAFE_ID.fullmatch(value.strip()):
        raise FederationConfigError(f"{field} must be a safe non-empty identifier")
    return value.strip()


def _as_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        if value.strip().lower() in {"true", "1", "yes", "on"}:
            return True
        if value.strip().lower() in {"false", "0", "no", "off"}:
            return False
    return default


def _bounded_timeout(value: Any, default: float) -> float:
    try:
        parsed = float(value) if value is not None else default
    except (TypeError, ValueError):
        return default
    return min(300.0, max(1.0, parsed))


def _normalize_base_url(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise FederationConfigError("Peer base_url is required")
    parts = urlsplit(value.strip())
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        raise FederationConfigError("Peer base_url must be an http(s) origin")
    if parts.username or parts.password or parts.query or parts.fragment:
        raise FederationConfigError("Peer base_url must not contain credentials, query, or fragment")
    path = parts.path.rstrip("/")
    return urlunsplit((parts.scheme, parts.netloc, path, "", ""))
