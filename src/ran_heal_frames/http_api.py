"""Standard-library ThreadingHTTPServer API for RAN self-healing stream operations."""

from __future__ import annotations

import base64
import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse

from ran_heal_frames.cell_stream_mux import (
    BufferQuotaExceededError,
    SessionAlreadyOpenError,
    SessionNotRegisteredError,
)
from ran_heal_frames.coordinator import RanHealPipeline
from ran_heal_frames.tower_checkpoint_db import (
    OptimisticLockError,
    SessionNotFoundError,
    TopologyVersionNotFoundError,
)

REGISTERED_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service and topology health snapshot"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {"method": "GET", "path": "/api/v1/topology/versions", "summary": "List RAN topology policy versions"},
    {"method": "POST", "path": "/api/v1/topology/versions", "summary": "Publish topology policy version with CAS"},
    {"method": "POST", "path": "/api/v1/topology/rollback", "summary": "Rollback topology version and isolate stale sessions"},
    {"method": "POST", "path": "/api/v1/sessions", "summary": "Open base-station self-healing SSE stream session"},
    {"method": "POST", "path": "/api/v1/sessions/<session_id>/chunks", "summary": "Feed incremental SSE chunk into session"},
    {"method": "POST", "path": "/api/v1/sessions/<session_id>/finish", "summary": "Finalize session EOF and retrieve report"},
    {"method": "GET", "path": "/api/v1/orders", "summary": "List committed safe work-orders and active NE leases"},
    {"method": "GET", "path": "/api/v1/quarantine", "summary": "List quarantined malformed or conflicting frames"},
    {"method": "GET", "path": "/api/v1/batches", "summary": "List sealed batch conclusions with per-order verdicts"},
    {"method": "GET", "path": "/api/v1/batches/<batch_id>", "summary": "Fetch one batch conclusion and its per-order checklist"},
)


class RanHealHttpServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: RanHealPipeline,
    ) -> None:
        self.pipeline = pipeline
        super().__init__(server_address, RanHealRequestHandler)


class RanHealRequestHandler(BaseHTTPRequestHandler):
    server: RanHealHttpServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        try:
            if path == "/healthz":
                self._send_json(HTTPStatus.OK, self.server.pipeline.health_snapshot())
                return
            if path == "/routes":
                self._send_json(HTTPStatus.OK, {"ok": True, "routes": list(REGISTERED_ROUTES)})
                return
            if path == "/api/v1/topology/versions":
                versions = [t.to_dict() for t in self.server.pipeline.store.list_topologies()]
                active = self.server.pipeline.store.get_active_topology()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "active_version": active.version,
                        "active_policy_epoch": active.policy_epoch,
                        "versions": versions,
                    },
                )
                return
            if path == "/api/v1/orders":
                orders = [o.to_dict() for o in self.server.pipeline.store.list_orders()]
                leases = [lease.to_dict() for lease in self.server.pipeline.store.list_active_leases()]
                self._send_json(
                    HTTPStatus.OK,
                    {"ok": True, "orders": orders, "active_leases": leases},
                )
                return
            if path == "/api/v1/quarantine":
                records = [q.to_dict() for q in self.server.pipeline.store.list_quarantine()]
                self._send_json(HTTPStatus.OK, {"ok": True, "records": records})
                return
            batch_list_paths = (
                "/api/v1/batches",
                "/api/v1/batch-conclusions",
                "/api/v1/batch_conclusions",
            )
            batch_detail_prefixes = (
                "/api/v1/batches/",
                "/api/v1/batch-conclusions/",
                "/api/v1/batch_conclusions/",
            )
            if path in batch_list_paths:
                batches = [
                    b.to_dict()
                    for b in self.server.pipeline.store.list_batch_conclusions()
                ]
                self._send_json(HTTPStatus.OK, {"ok": True, "batches": batches})
                return
            for prefix in batch_detail_prefixes:
                if path.startswith(prefix):
                    batch_id = path[len(prefix) :].strip("/")
                    conclusion = self.server.pipeline.store.get_batch_conclusion(batch_id)
                    if conclusion is None:
                        self._send_json(
                            HTTPStatus.NOT_FOUND,
                            {"ok": False, "error": f"Batch conclusion not found: {batch_id}"},
                        )
                        return
                    self._send_json(
                        HTTPStatus.OK, {"ok": True, "batch": conclusion.to_dict()}
                    )
                    return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Route not found: {path}"})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        try:
            if path == "/api/v1/topology/versions":
                body = self._read_json_body()
                result = self.server.pipeline.publish_topology(
                    expected_version=int(body["expected_version"]),
                    cluster_id=str(body.get("cluster_id", "ran-north-01")),
                    description=str(body.get("description", "Updated topology")),
                    allowed_nes=list(body["allowed_nes"]),
                    neighbors=dict(body.get("neighbors", {})),
                    allowed_commands=list(body["allowed_commands"]),
                    disruptive_commands=list(body["disruptive_commands"]),
                    max_cluster_disruptive=int(body.get("max_cluster_disruptive", 2)),
                )
                self._send_json(HTTPStatus.CREATED, {"ok": True, **result})
                return

            if path == "/api/v1/topology/rollback":
                body = self._read_json_body()
                result = self.server.pipeline.rollback_topology(
                    expected_version=int(body["expected_version"]),
                    target_version=int(body["target_version"]),
                )
                self._send_json(HTTPStatus.OK, {"ok": True, **result})
                return

            if path == "/api/v1/sessions":
                body = self._read_json_body()
                session_id = str(body["session_id"]).strip()
                ne_id = str(body["ne_id"]).strip()
                if not session_id or not ne_id:
                    raise ValueError("session_id and ne_id are required")
                info = self.server.pipeline.open_session(session_id, ne_id)
                self._send_json(HTTPStatus.CREATED, {"ok": True, "session": info})
                return

            parts = [seg for seg in path.split("/") if seg]
            if len(parts) == 5 and parts[:3] == ["api", "v1", "sessions"]:
                session_id, action = parts[3], parts[4]
                if action == "chunks":
                    raw_chunk = self._read_chunk_bytes()
                    result = self.server.pipeline.feed_bytes(session_id, raw_chunk)
                    self._send_json(HTTPStatus.OK, {"ok": True, **result})
                    return
                if action == "finish":
                    result = self.server.pipeline.finish_session(session_id)
                    self._send_json(HTTPStatus.OK, {"ok": True, **result})
                    return

            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Route not found: {path}"})
        except (ValueError, KeyError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
        except (OptimisticLockError, SessionAlreadyOpenError) as exc:
            self._send_json(HTTPStatus.CONFLICT, {"ok": False, "error": str(exc)})
        except (SessionNotFoundError, SessionNotRegisteredError, TopologyVersionNotFoundError) as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc)})
        except BufferQuotaExceededError as exc:
            self._send_json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"ok": False, "error": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})

    def _read_raw_body(self) -> bytes:
        length_header = self.headers.get("Content-Length", "0")
        length = int(length_header)
        if length <= 0:
            return b""
        return self.rfile.read(length)

    def _read_json_body(self) -> dict[str, Any]:
        raw = self._read_raw_body()
        if not raw:
            return {}
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Request body must be a JSON object")
        return data

    def _read_chunk_bytes(self) -> bytes:
        content_type = (self.headers.get("Content-Type") or "").lower()
        raw = self._read_raw_body()
        if "application/json" in content_type:
            body = json.loads(raw.decode("utf-8"))
            if "chunk_b64" in body:
                return base64.b64decode(body["chunk_b64"])
            if "chunk_text" in body:
                return str(body["chunk_text"]).encode("utf-8")
            raise ValueError("JSON chunk payload requires 'chunk_text' or 'chunk_b64'")
        return raw

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def create_http_server(
    host: str, port: int, pipeline: RanHealPipeline
) -> RanHealHttpServer:
    return RanHealHttpServer((host, int(port)), pipeline)
