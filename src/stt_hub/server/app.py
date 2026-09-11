"""SQLite-backed STT Hub Control Plane HTTP API."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import secrets
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from fastapi import FastAPI, File, Form, Header, HTTPException, Request, UploadFile
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, Response

from ..contracts import JOB_STATES, SOURCE_TYPES, TERMINAL_STATES, normalize_result


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _decode_json(value: str | None, default: Any) -> Any:
    if not value:
        return default
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return default


def _cursor(value: str) -> tuple[str, str]:
    try:
        raw = base64.urlsafe_b64decode(value.encode("ascii") + b"===").decode()
        created, job_id = raw.split("|", 1)
        return created, job_id
    except Exception as exc:  # pragma: no cover - defensive envelope
        raise HTTPException(400, detail=_error("invalid_cursor", "invalid cursor")) from exc


def _make_cursor(created: str, job_id: str) -> str:
    return base64.urlsafe_b64encode(f"{created}|{job_id}".encode()).decode().rstrip("=")


def _error(code: str, message: str, retryable: bool = False, request_id: str | None = None) -> dict[str, Any]:
    return {"error": {"code": code, "message": message, "retryable": retryable, "request_id": request_id or f"req_{uuid.uuid4().hex}"}}


class Store:
    def __init__(self, path: Path, storage: Path, lease_seconds: int = 300, max_upload_bytes: int = 2 * 1024**3):
        self.path = path
        self.storage = storage
        self.lease_seconds = lease_seconds
        self.max_upload_bytes = max_upload_bytes
        self.storage.joinpath("inputs").mkdir(parents=True, exist_ok=True)
        self.storage.joinpath("results").mkdir(parents=True, exist_ok=True)
        self._init()

    def conn(self) -> sqlite3.Connection:
        c = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA busy_timeout=30000")
        c.execute("PRAGMA foreign_keys=ON")
        return c

    def _init(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.conn() as c:
            c.executescript("""
              CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY, client_hash TEXT NOT NULL, idempotency_key TEXT,
                request_fingerprint TEXT,
                source_type TEXT NOT NULL, input_path TEXT, source_url TEXT,
                filename TEXT, model TEXT NOT NULL, language TEXT, diarize INTEGER NOT NULL,
                min_speakers INTEGER, max_speakers INTEGER, metadata TEXT NOT NULL,
                status TEXT NOT NULL, progress REAL NOT NULL DEFAULT 0,
                attempt INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 3,
                worker_id TEXT, lease_token TEXT, lease_expires_at REAL, error TEXT,
                result_path TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                started_at TEXT, completed_at TEXT,
                UNIQUE(client_hash, idempotency_key)
              );
              CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(status, created_at);
              CREATE INDEX IF NOT EXISTS jobs_client ON jobs(client_hash, created_at);
              CREATE TABLE IF NOT EXISTS workers (
                id TEXT PRIMARY KEY, protocol_version TEXT NOT NULL, capabilities TEXT NOT NULL,
                status TEXT NOT NULL, last_seen REAL NOT NULL, current_job_id TEXT
              );
            """)
            columns = {row[1] for row in c.execute("PRAGMA table_info(jobs)")}
            if "request_fingerprint" not in columns:
                c.execute("ALTER TABLE jobs ADD COLUMN request_fingerprint TEXT")

    def _requeue_expired(self, c: sqlite3.Connection) -> None:
        now = time.time()
        rows = c.execute("SELECT * FROM jobs WHERE status IN ('assigned','processing') AND lease_expires_at < ?", (now,)).fetchall()
        for row in rows:
            if row["attempt"] < row["max_attempts"]:
                c.execute("UPDATE jobs SET status='queued', worker_id=NULL, lease_token=NULL, lease_expires_at=NULL, updated_at=? WHERE id=?", (_now(), row["id"]))
            else:
                error = _json({"code": "lease_expired", "message": "worker lease expired", "retryable": False})
                c.execute("UPDATE jobs SET status='failed', error=?, lease_token=NULL, lease_expires_at=NULL, updated_at=?, completed_at=? WHERE id=?", (error, _now(), _now(), row["id"]))

    def existing_idempotent(self, client_hash: str, key: str | None, fingerprint: str | None = None) -> sqlite3.Row | None:
        if not key:
            return None
        with self.conn() as c:
            self._requeue_expired(c)
            row = c.execute("SELECT * FROM jobs WHERE client_hash=? AND idempotency_key=?", (client_hash, key)).fetchone()
            if row and fingerprint and row["request_fingerprint"] and row["request_fingerprint"] != fingerprint:
                raise ValueError("Idempotency-Key was reused for a different request")
            return row

    def create(self, *, client_hash: str, key: str | None, request_fingerprint: str | None, source_type: str, input_path: str | None, source_url: str | None, filename: str | None, model: str, language: str | None, diarize: bool, min_speakers: int | None, max_speakers: int | None, metadata: dict[str, Any], job_id: str | None = None) -> sqlite3.Row:
        job_id = job_id or f"tr_{uuid.uuid4().hex}"
        now = _now()
        with self.conn() as c:
            self._requeue_expired(c)
            try:
                c.execute("""INSERT INTO jobs (id,client_hash,idempotency_key,request_fingerprint,source_type,input_path,source_url,filename,model,language,diarize,min_speakers,max_speakers,metadata,status,created_at,updated_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", (job_id, client_hash, key, request_fingerprint, source_type, input_path, source_url, filename, model, language, int(diarize), min_speakers, max_speakers, _json(metadata), "queued", now, now))
            except sqlite3.IntegrityError as exc:
                if key:
                    row = c.execute("SELECT * FROM jobs WHERE client_hash=? AND idempotency_key=?", (client_hash, key)).fetchone()
                    if row and request_fingerprint and row["request_fingerprint"] and row["request_fingerprint"] != request_fingerprint:
                        raise ValueError("Idempotency-Key was reused for a different request")
                    return row
                raise exc
            return c.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()

    def get(self, job_id: str, client_hash: str | None = None) -> sqlite3.Row | None:
        with self.conn() as c:
            self._requeue_expired(c)
            q, args = "SELECT * FROM jobs WHERE id=?", [job_id]
            if client_hash:
                q += " AND client_hash=?"; args.append(client_hash)
            return c.execute(q, args).fetchone()

    def list(self, client_hash: str, status: str | None, limit: int, cursor: str | None) -> tuple[list[sqlite3.Row], str | None]:
        with self.conn() as c:
            self._requeue_expired(c)
            q = "SELECT * FROM jobs WHERE client_hash=?"; args: list[Any] = [client_hash]
            if status:
                q += " AND status=?"; args.append(status)
            if cursor:
                created, job_id = _cursor(cursor); q += " AND (created_at > ? OR (created_at = ? AND id > ?))"; args.extend([created, created, job_id])
            q += " ORDER BY created_at,id LIMIT ?"; args.append(limit + 1)
            rows = c.execute(q, args).fetchall()
            next_cursor = _make_cursor(rows[limit - 1]["created_at"], rows[limit - 1]["id"]) if len(rows) > limit else None
            return rows[:limit], next_cursor

    def register_worker(self, worker_id: str, protocol: str, capabilities: dict[str, Any]) -> sqlite3.Row:
        with self.conn() as c:
            c.execute("INSERT INTO workers(id,protocol_version,capabilities,status,last_seen) VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET protocol_version=excluded.protocol_version, capabilities=excluded.capabilities, status='online', last_seen=excluded.last_seen", (worker_id, protocol, _json(capabilities), "online", time.time()))
            return c.execute("SELECT * FROM workers WHERE id=?", (worker_id,)).fetchone()

    def heartbeat(self, worker_id: str, job_id: str | None, lease: str | None, progress: float | None) -> sqlite3.Row | None:
        with self.conn() as c:
            c.execute("UPDATE workers SET status='online',last_seen=?,current_job_id=? WHERE id=?", (time.time(), job_id, worker_id))
            if job_id and lease:
                row = c.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
                if row and row["worker_id"] == worker_id and row["lease_token"] == lease and row["status"] in ("assigned", "processing"):
                    c.execute("UPDATE jobs SET lease_expires_at=?,progress=COALESCE(?,progress),updated_at=? WHERE id=?", (time.time() + self.lease_seconds, progress, _now(), job_id))
            return c.execute("SELECT * FROM workers WHERE id=?", (worker_id,)).fetchone()

    def claim(self, worker_id: str, wait: int = 0) -> tuple[sqlite3.Row | None, str | None]:
        deadline = time.monotonic() + min(max(wait, 0), 60)
        while True:
            with self.conn() as c:
                c.execute("BEGIN IMMEDIATE")
                self._requeue_expired(c)
                worker = c.execute("SELECT * FROM workers WHERE id=?", (worker_id,)).fetchone()
                if not worker:
                    raise KeyError("worker not registered")
                capabilities = _decode_json(worker["capabilities"], {})
                models = set(capabilities.get("models") or capabilities.get("model_ids") or [])
                features = set(capabilities.get("features") or [])
                rows = c.execute("SELECT * FROM jobs WHERE status='queued' ORDER BY created_at,id").fetchall()
                selected = None
                for row in rows:
                    model_ok = not models or row["model"] in models or row["model"] == "auto"
                    diarize_ok = not row["diarize"] or "diarization" in features or capabilities.get("diarize") is True or capabilities.get("diarization") is True
                    if model_ok and diarize_ok:
                        selected = row; break
                if selected:
                    lease = secrets.token_urlsafe(32); now = _now()
                    updated = c.execute("UPDATE jobs SET status='assigned',attempt=attempt+1,worker_id=?,lease_token=?,lease_expires_at=?,updated_at=? WHERE id=? AND status='queued'", (worker_id, lease, time.time() + self.lease_seconds, now, selected["id"]))
                    if updated.rowcount != 1:
                        c.rollback()
                        continue
                    result = c.execute("SELECT * FROM jobs WHERE id=?", (selected["id"],)).fetchone()
                    c.commit()
                    return result, lease
                c.commit()
            if time.monotonic() >= deadline:
                return None, None
            time.sleep(0.25)

    def mutate(self, job_id: str, worker_id: str, lease: str, operation: str, payload: dict[str, Any] | None = None) -> sqlite3.Row:
        payload = payload or {}
        with self.conn() as c:
            self._requeue_expired(c)
            row = c.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                raise KeyError("job not found")
            if row["worker_id"] != worker_id or row["lease_token"] != lease:
                raise PermissionError("lease does not belong to worker")
            if operation == "start":
                if row["status"] == "processing": return row
                if row["status"] != "assigned": raise ValueError("job cannot be started")
                c.execute("UPDATE jobs SET status='processing',started_at=COALESCE(started_at,?),updated_at=?,lease_expires_at=? WHERE id=?", (_now(), _now(), time.time()+self.lease_seconds, job_id))
            elif operation == "progress":
                if row["status"] not in ("assigned", "processing"): raise ValueError("job cannot receive progress")
                progress = min(max(float(payload.get("progress", 0)), 0), 1)
                c.execute("UPDATE jobs SET status='processing',progress=?,updated_at=?,lease_expires_at=? WHERE id=?", (progress, _now(), time.time()+self.lease_seconds, job_id))
            elif operation == "complete":
                if row["status"] == "completed": return row
                if row["status"] not in ("assigned", "processing"): raise ValueError("job cannot be completed")
                result = normalize_result(payload.get("result"))
                result_dir = self.storage / "results" / job_id; result_dir.mkdir(parents=True, exist_ok=True)
                result_path = result_dir / "result.json"; result_path.write_text(_json(result), encoding="utf-8")
                (result_dir / "transcript.txt").write_text(str(result.get("text", "")), encoding="utf-8")
                srt = result.get("srt")
                if not isinstance(srt, str): srt = _srt(result.get("segments", []))
                (result_dir / "transcript.srt").write_text(srt, encoding="utf-8")
                c.execute("UPDATE jobs SET status='completed',progress=1,result_path=?,error=NULL,lease_expires_at=NULL,updated_at=?,completed_at=? WHERE id=?", (str(result_path), _now(), _now(), job_id))
            elif operation == "fail":
                message = str(payload.get("message") or "worker failed")[:2000]; retryable = bool(payload.get("retryable", True))
                terminal = (not retryable) or row["attempt"] >= row["max_attempts"]
                status = "failed" if terminal else "queued"
                error = _json({"code": str(payload.get("code") or "worker_failed"), "message": message, "retryable": not terminal})
                c.execute("UPDATE jobs SET status=?,error=?,worker_id=NULL,lease_token=NULL,lease_expires_at=NULL,updated_at=?,completed_at=? WHERE id=?", (status, error, _now(), _now() if terminal else None, job_id))
            else:
                raise ValueError("unsupported mutation")
            return c.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()

    def cancel(self, job_id: str, client_hash: str) -> sqlite3.Row:
        with self.conn() as c:
            row = c.execute("SELECT * FROM jobs WHERE id=? AND client_hash=?", (job_id, client_hash)).fetchone()
            if not row: raise KeyError("job not found")
            if row["status"] not in TERMINAL_STATES:
                c.execute("UPDATE jobs SET status='cancelled',worker_id=NULL,lease_token=NULL,lease_expires_at=NULL,updated_at=?,completed_at=? WHERE id=?", (_now(), _now(), job_id))
            return c.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()


def _srt(segments: list[dict[str, Any]]) -> str:
    out = []
    for i, s in enumerate(segments, 1):
        if s.get("start") is None or s.get("end") is None: continue
        out.append(f"{i}\n{_srt_time(float(s['start']))} --> {_srt_time(float(s['end']))}\n{s.get('speaker', '') + ': ' if s.get('speaker') else ''}{s.get('text','')}\n")
    return "\n".join(out)


def _srt_time(seconds: float) -> str:
    ms = max(0, int(seconds * 1000)); h, ms = divmod(ms, 3600000); m, ms = divmod(ms, 60000); s, ms = divmod(ms, 1000)
    return f"{h:02d}:{m:02d}:{s:02d},{ms:03d}"


def _job(row: sqlite3.Row) -> dict[str, Any]:
    return {"id": row["id"], "status": row["status"], "progress": row["progress"], "source_type": row["source_type"], "model": row["model"], "language": row["language"], "diarize": bool(row["diarize"]), "min_speakers": row["min_speakers"], "max_speakers": row["max_speakers"], "attempt": row["attempt"], "max_attempts": row["max_attempts"], "worker_id": row["worker_id"], "error": _decode_json(row["error"], None), "metadata": _decode_json(row["metadata"], {}), "created_at": row["created_at"], "updated_at": row["updated_at"], "started_at": row["started_at"], "completed_at": row["completed_at"]}


def create_app(*, db_path: str | Path | None = None, storage_dir: str | Path | None = None, client_token: str | None = None, worker_token: str | None = None, lease_seconds: int | None = None, max_upload_bytes: int | None = None) -> FastAPI:
    client_token = client_token if client_token is not None else os.environ.get("STT_HUB_CLIENT_TOKEN", "")
    worker_token = worker_token if worker_token is not None else os.environ.get("STT_HUB_WORKER_TOKEN", "")
    db_path = Path(db_path or os.environ.get("STT_HUB_DB", "./data/stt-hub.sqlite3"))
    storage_dir = Path(storage_dir or os.environ.get("STT_HUB_STORAGE", "./data/storage"))
    store = Store(db_path, storage_dir, int(lease_seconds or os.environ.get("STT_HUB_LEASE_SECONDS", 300)), int(max_upload_bytes or os.environ.get("STT_HUB_MAX_UPLOAD_BYTES", 2 * 1024**3)))
    app = FastAPI(title="STT Hub Control Plane", version="1.0")
    app.state.store = store

    @app.exception_handler(HTTPException)
    async def http_error(_request: Request, exc: HTTPException) -> JSONResponse:
        detail = exc.detail if isinstance(exc.detail, dict) and "error" in exc.detail else _error("http_error", str(exc.detail))
        return JSONResponse(status_code=exc.status_code, content=detail)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_request: Request, exc: RequestValidationError) -> JSONResponse:
        return JSONResponse(status_code=422, content=_error("invalid_request", "request validation failed"))

    def auth_client(authorization: str | None) -> str:
        if not client_token or not authorization or not authorization.startswith("Bearer ") or not secrets.compare_digest(authorization[7:], client_token):
            raise HTTPException(401, detail=_error("unauthorized", "valid client bearer token required"))
        return _hash_token(client_token)

    def auth_worker(authorization: str | None) -> None:
        if not worker_token or not authorization or not authorization.startswith("Bearer ") or not secrets.compare_digest(authorization[7:], worker_token):
            raise HTTPException(401, detail=_error("unauthorized", "valid worker bearer token required"))

    def request_id(request: Request) -> str:
        return request.headers.get("X-Request-ID") or f"req_{uuid.uuid4().hex}"

    @app.get("/healthz")
    def health() -> dict[str, Any]:
        return {"ok": True, "service": "stt-hub-control-plane", "time": _now()}

    async def upload_to_disk(file: UploadFile, job_id: str) -> tuple[str, str]:
        suffix = Path(file.filename or "input.bin").suffix[:16] or ".bin"
        target = store.storage / "inputs" / f"{job_id}{suffix}"
        size = 0
        try:
            with target.open("wb") as handle:
                while chunk := await file.read(1024 * 1024):
                    size += len(chunk)
                    if size > store.max_upload_bytes:
                        raise HTTPException(413, detail=_error("payload_too_large", "upload exceeds configured limit"))
                    handle.write(chunk)
        except Exception:
            target.unlink(missing_ok=True)
            raise
        return str(target), Path(file.filename or "input.bin").name

    def parse_meta(value: str | None) -> dict[str, Any]:
        try:
            data = json.loads(value) if value else {}
        except json.JSONDecodeError as exc:
            raise HTTPException(422, detail=_error("invalid_request", "metadata must be valid JSON")) from exc
        if not isinstance(data, dict): raise HTTPException(422, detail=_error("invalid_request", "metadata must be an object"))
        return data

    def fingerprint(value: Any) -> str:
        return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    async def create_upload(request: Request, file: UploadFile, model: str = Form("whisperx-large-v3"), language: str | None = Form("zh"), diarize: bool = Form(False), min_speakers: int | None = Form(None), max_speakers: int | None = Form(None), metadata: str | None = Form(None), authorization: str | None = Header(None), idempotency_key: str | None = Header(None, alias="Idempotency-Key")) -> dict[str, Any]:
        identity = auth_client(authorization)
        parsed_metadata = parse_meta(metadata)
        provisional = f"tr_{uuid.uuid4().hex}"
        input_path, filename = await upload_to_disk(file, provisional)
        request_fingerprint = fingerprint({"source_type": "upload", "sha256": _file_hash(Path(input_path)), "filename": filename, "model": model, "language": language, "diarize": diarize, "min_speakers": min_speakers, "max_speakers": max_speakers, "metadata": parsed_metadata})
        try:
            old = store.existing_idempotent(identity, idempotency_key, request_fingerprint)
            if old:
                Path(input_path).unlink(missing_ok=True)
                return _job(old)
            row = store.create(client_hash=identity, key=idempotency_key, request_fingerprint=request_fingerprint, source_type="upload", input_path=input_path, source_url=None, filename=filename, model=model, language=language, diarize=diarize, min_speakers=min_speakers, max_speakers=max_speakers, metadata=parsed_metadata, job_id=provisional)
            if row["id"] != provisional:
                Path(input_path).unlink(missing_ok=True)
        except ValueError as exc:
            Path(input_path).unlink(missing_ok=True)
            raise HTTPException(409, detail=_error("idempotency_conflict", str(exc))) from exc
        return _job(row)

    @app.post("/v1/transcriptions", status_code=202)
    async def submit_upload(request: Request, file: UploadFile = File(...), model: str = Form("whisperx-large-v3"), language: str | None = Form("zh"), diarize: bool = Form(False), min_speakers: int | None = Form(None), max_speakers: int | None = Form(None), metadata: str | None = Form(None), authorization: str | None = Header(None), idempotency_key: str | None = Header(None, alias="Idempotency-Key")) -> dict[str, Any]:
        return await create_upload(request, file, model, language, diarize, min_speakers, max_speakers, metadata, authorization, idempotency_key)

    @app.post("/v1/transcriptions/from-url", status_code=202)
    async def submit_url(payload: dict[str, Any], authorization: str | None = Header(None), idempotency_key: str | None = Header(None, alias="Idempotency-Key")) -> dict[str, Any]:
        url = payload.get("source_url")
        if not isinstance(url, str) or urlparse(url).scheme not in ({"https"} | ({"http"} if os.environ.get("STT_HUB_ALLOW_PRIVATE_HTTP") == "1" else set())):
            raise HTTPException(422, detail=_error("invalid_source", "source_url must be HTTPS"))
        identity = auth_client(authorization); model = str(payload.get("model") or "whisperx-large-v3"); language = payload.get("language", "zh"); diarize = bool(payload.get("diarize", False)); metadata = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
        request_fingerprint = fingerprint({"source_type": "url", "source_url": url, "model": model, "language": language, "diarize": diarize, "min_speakers": payload.get("min_speakers"), "max_speakers": payload.get("max_speakers"), "metadata": metadata})
        try:
            old = store.existing_idempotent(identity, idempotency_key, request_fingerprint)
            if old: return _job(old)
            row = store.create(client_hash=identity, key=idempotency_key, request_fingerprint=request_fingerprint, source_type="url", input_path=None, source_url=url, filename=None, model=model, language=language, diarize=diarize, min_speakers=payload.get("min_speakers"), max_speakers=payload.get("max_speakers"), metadata=metadata)
        except ValueError as exc:
            raise HTTPException(409, detail=_error("idempotency_conflict", str(exc))) from exc
        return _job(row)

    @app.get("/v1/transcriptions/{job_id}")
    def read_job(job_id: str, authorization: str | None = Header(None)) -> dict[str, Any]:
        row = store.get(job_id, auth_client(authorization));
        if not row: raise HTTPException(404, detail=_error("not_found", "transcription not found"))
        return _job(row)

    @app.get("/v1/transcriptions")
    def list_jobs(status: str | None = None, limit: int = 50, cursor: str | None = None, authorization: str | None = Header(None)) -> dict[str, Any]:
        if status and status not in JOB_STATES: raise HTTPException(400, detail=_error("invalid_request", "invalid status"))
        rows, next_cursor = store.list(auth_client(authorization), status, min(max(limit, 1), 100), cursor)
        return {"items": [_job(r) for r in rows], "next_cursor": next_cursor}

    @app.post("/v1/transcriptions/{job_id}/cancel")
    def cancel_job(job_id: str, authorization: str | None = Header(None)) -> dict[str, Any]:
        try: return _job(store.cancel(job_id, auth_client(authorization)))
        except KeyError as exc: raise HTTPException(404, detail=_error("not_found", "transcription not found")) from exc

    @app.get("/v1/transcriptions/{job_id}/result")
    def read_result(job_id: str, authorization: str | None = Header(None)) -> dict[str, Any]:
        row = store.get(job_id, auth_client(authorization));
        if not row: raise HTTPException(404, detail=_error("not_found", "transcription not found"))
        if row["status"] != "completed": raise HTTPException(409, detail=_error("not_ready", "result is not available", True))
        return json.loads(Path(row["result_path"]).read_text(encoding="utf-8"))

    @app.get("/v1/transcriptions/{job_id}/artifact/{artifact}")
    def read_artifact(job_id: str, artifact: str, authorization: str | None = Header(None)) -> FileResponse:
        row = store.get(job_id, auth_client(authorization));
        if not row: raise HTTPException(404, detail=_error("not_found", "transcription not found"))
        if row["status"] != "completed" or artifact not in {"json", "txt", "srt"}: raise HTTPException(404, detail=_error("not_found", "artifact not found"))
        paths = {"json": "result.json", "txt": "transcript.txt", "srt": "transcript.srt"}; path = store.storage / "results" / job_id / paths[artifact]
        return FileResponse(path, media_type="application/json" if artifact == "json" else "text/plain")

    @app.post("/internal/v1/workers/register")
    def register_worker(payload: dict[str, Any], authorization: str | None = Header(None)) -> dict[str, Any]:
        auth_worker(authorization); worker_id = payload.get("worker_id")
        if not isinstance(worker_id, str) or not worker_id or not isinstance(payload.get("capabilities", {}), dict): raise HTTPException(422, detail=_error("invalid_request", "worker_id and capabilities are required"))
        row = store.register_worker(worker_id, str(payload.get("protocol_version") or "1"), payload["capabilities"])
        return {"worker_id": row["id"], "protocol_version": row["protocol_version"], "capabilities": _decode_json(row["capabilities"], {}), "status": row["status"]}

    @app.post("/internal/v1/workers/{worker_id}/heartbeat")
    def heartbeat(worker_id: str, payload: dict[str, Any] | None = None, authorization: str | None = Header(None)) -> dict[str, Any]:
        auth_worker(authorization); payload = payload or {}; row = store.heartbeat(worker_id, payload.get("job_id"), payload.get("lease_token"), payload.get("progress"));
        if not row: raise HTTPException(404, detail=_error("not_found", "worker not registered"))
        return {"worker_id": worker_id, "status": row["status"], "last_seen": row["last_seen"]}

    @app.post("/internal/v1/workers/{worker_id}/jobs/claim")
    async def claim(worker_id: str, payload: dict[str, Any] | None = None, authorization: str | None = Header(None)) -> Response:
        auth_worker(authorization); payload = payload or {}
        try: row, lease = await asyncio.to_thread(store.claim, worker_id, int(payload.get("wait_seconds", 0)))
        except KeyError as exc: raise HTTPException(404, detail=_error("not_found", "worker not registered")) from exc
        if not row: return Response(status_code=204)
        data = _job(row); data["lease_token"] = lease
        if row["source_type"] == "url": data["source_url"] = row["source_url"]
        return JSONResponse(data)

    def worker_mutation(job_id: str, operation: str, payload: dict[str, Any] | None, authorization: str | None, worker_id: str | None, lease_token: str | None) -> dict[str, Any]:
        auth_worker(authorization)
        if not worker_id: raise HTTPException(401, detail=_error("missing_worker_id", "X-Worker-ID is required"))
        if not lease_token: raise HTTPException(401, detail=_error("missing_lease", "X-Lease-Token is required"))
        try: return _job(store.mutate(job_id, worker_id, lease_token, operation, payload))
        except KeyError as exc: raise HTTPException(404, detail=_error("not_found", "job not found")) from exc
        except PermissionError as exc: raise HTTPException(403, detail=_error("lease_mismatch", str(exc))) from exc
        except (ValueError, TypeError) as exc: raise HTTPException(409, detail=_error("invalid_state", str(exc))) from exc

    @app.get("/internal/v1/jobs/{job_id}/input")
    def job_input(job_id: str, authorization: str | None = Header(None), lease_token: str | None = Header(None, alias="X-Lease-Token"), worker_id: str | None = Header(None, alias="X-Worker-ID")) -> Response:
        auth_worker(authorization); row = store.get(job_id)
        if not row: raise HTTPException(404, detail=_error("not_found", "job not found"))
        if not worker_id: raise HTTPException(401, detail=_error("missing_worker_id", "X-Worker-ID is required"))
        if row["worker_id"] != worker_id or row["lease_token"] != lease_token: raise HTTPException(403, detail=_error("lease_mismatch", "lease does not belong to worker"))
        if row["source_type"] == "url": return JSONResponse({"source_type": "url", "source_url": row["source_url"]})
        return FileResponse(row["input_path"], filename=row["filename"] or "input.bin", media_type="application/octet-stream")

    @app.post("/internal/v1/jobs/{job_id}/start")
    def start(job_id: str, payload: dict[str, Any] | None = None, worker_id: str | None = Header(None, alias="X-Worker-ID"), authorization: str | None = Header(None), lease_token: str | None = Header(None, alias="X-Lease-Token")) -> dict[str, Any]:
        return worker_mutation(job_id, "start", payload, authorization, worker_id, lease_token)

    @app.post("/internal/v1/jobs/{job_id}/progress")
    def progress(job_id: str, payload: dict[str, Any], worker_id: str | None = Header(None, alias="X-Worker-ID"), authorization: str | None = Header(None), lease_token: str | None = Header(None, alias="X-Lease-Token")) -> dict[str, Any]:
        return worker_mutation(job_id, "progress", payload, authorization, worker_id, lease_token)

    @app.post("/internal/v1/jobs/{job_id}/complete")
    def complete(job_id: str, payload: dict[str, Any], worker_id: str | None = Header(None, alias="X-Worker-ID"), authorization: str | None = Header(None), lease_token: str | None = Header(None, alias="X-Lease-Token")) -> dict[str, Any]:
        return worker_mutation(job_id, "complete", payload, authorization, worker_id, lease_token)

    @app.post("/internal/v1/jobs/{job_id}/fail")
    def fail(job_id: str, payload: dict[str, Any], worker_id: str | None = Header(None, alias="X-Worker-ID"), authorization: str | None = Header(None), lease_token: str | None = Header(None, alias="X-Lease-Token")) -> dict[str, Any]:
        return worker_mutation(job_id, "fail", payload, authorization, worker_id, lease_token)

    return app


app = create_app()
