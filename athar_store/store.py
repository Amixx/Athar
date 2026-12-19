"""Filesystem-backed baseline / approval / review-history store.

The store is the durable system of record that makes Athar's value compound
per project: it retains the accepted IFC baseline (content-addressed), an
immutable append-only event log of every review/approval/rejection, and a
materialized pointer to the currently-accepted version per model lineage.

Integration layer: depends on the core engine (`diff_files`) and policy gate
(`evaluate_report`), never the reverse.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from athar.bottom.parser import open_ifc
from athar.check import evaluate_report
from athar.engine import diff_files

_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_DEFAULT_ROOT_ENV = "ATHAR_STORE_ROOT"


class StoreError(Exception):
    """Base error for store operations."""


class UnknownBaselineError(StoreError):
    """Raised when an operation needs a baseline that does not exist yet."""


class UnknownReviewError(StoreError):
    """Raised when an approval/rejection references a missing review event."""


def default_root() -> Path:
    """Resolve the store root from env or the per-user default."""
    env = os.environ.get(_DEFAULT_ROOT_ENV)
    if env:
        return Path(env)
    return Path.home() / ".athar" / "store"


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _validate_id(value: str, kind: str) -> str:
    if not isinstance(value, str) or not _ID_RE.match(value):
        raise StoreError(f"Invalid {kind} {value!r}: use only letters, digits, '.', '_', '-'")
    return value


def _file_sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


@contextmanager
def _project_lock(directory: Path):
    """Serialize project writers across processes. Closing the file releases the lock."""
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / ".lock").open("a+b") as handle:
        if os.name == "nt":
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(handle, fcntl.LOCK_EX)
        yield


class BaselineStore:
    """Persistent per-project baseline / approval / review history.

    Args:
        root: directory under which projects live. Defaults to
            ``$ATHAR_STORE_ROOT`` or ``~/.athar/store``.
        clock: injectable UTC-timestamp factory (for deterministic tests).
    """

    def __init__(self, root: str | Path | None = None, *, clock: Callable[[], str] | None = None) -> None:
        self.root = Path(root) if root is not None else default_root()
        self._clock = clock or _utc_now

    # ----- project lifecycle -------------------------------------------------

    def init_project(self, project_id: str, *, name: str | None = None) -> dict[str, Any]:
        """Create (or return) a project namespace."""
        _validate_id(project_id, "project_id")
        project_dir = self._project_dir(project_id)
        meta_path = project_dir / "project.json"
        if meta_path.exists():
            return _read_json(meta_path)
        (project_dir / "artifacts").mkdir(parents=True, exist_ok=True)
        (project_dir / "baselines").mkdir(parents=True, exist_ok=True)
        meta = {"project_id": project_id, "name": name or project_id, "created": self._clock()}
        _write_json(meta_path, meta)
        return meta

    def list_projects(self) -> list[dict[str, Any]]:
        """Every registered project, ordered by id."""
        projects_root = self.root / "projects"
        if not projects_root.is_dir():
            return []
        out: list[dict[str, Any]] = []
        for child in sorted(projects_root.iterdir()):
            meta = child / "project.json"
            if meta.is_file():
                out.append(_read_json(meta))
        return out

    # ----- baselines ---------------------------------------------------------

    def set_baseline(
        self,
        project_id: str,
        model_key: str,
        ifc_path: str | Path,
        *,
        actor: str,
        note: str | None = None,
    ) -> dict[str, Any]:
        """Bootstrap the first accepted version for a model lineage.

        No diff is run: this establishes the reference every later candidate is
        compared against. The file is ingested into the content-addressed store.
        """
        _validate_id(model_key, "model_key")
        self.init_project(project_id)
        artifact = self._ingest_artifact(project_id, ifc_path)
        return self._append_event(
            project_id,
            {
                "event": "baseline_set",
                "model_key": model_key,
                "actor": actor,
                "artifact": artifact,
                "note": note,
            },
        )

    def current_baseline(self, project_id: str, model_key: str) -> dict[str, Any] | None:
        """Return the accepted-version pointer, or None if unset."""
        _validate_id(project_id, "project_id")
        _validate_id(model_key, "model_key")
        pointer = self._baseline_path(project_id, model_key)
        if not pointer.is_file():
            return None
        return _read_json(pointer)

    # ----- review / approve / reject ----------------------------------------

    def review(
        self,
        project_id: str,
        model_key: str,
        candidate_path: str | Path,
        *,
        actor: str,
        policy: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Diff a candidate against the current baseline and record the verdict.

        Does not promote the candidate. The candidate is ingested at review time
        so the verdict is reproducible and a later approval is just a pointer
        flip. Raises ``UnknownBaselineError`` if no baseline exists yet.
        """
        baseline = self.current_baseline(project_id, model_key)
        if baseline is None:
            raise UnknownBaselineError(
                f"No baseline for {project_id}/{model_key}; call set_baseline first."
            )
        baseline_artifact = baseline["artifact"]
        baseline_path = self._artifact_path(project_id, baseline_artifact["sha256"])

        candidate_artifact = self._ingest_artifact(project_id, candidate_path)
        snapshot = self._artifact_path(project_id, candidate_artifact["sha256"])
        report = diff_files(str(baseline_path), str(snapshot))
        check = evaluate_report(report, policy or {})

        event = self._append_event(
            project_id,
            {
                "event": "review",
                "model_key": model_key,
                "actor": actor,
                "baseline_artifact": baseline_artifact,
                "candidate_artifact": candidate_artifact,
                "verdict": "pass" if check["ok"] else "fail",
                "has_policy": bool(policy),
                "check": check,
                "diff": {
                    "schemas": report.get("schemas"),
                    "stats": _stats_summary(report),
                },
            },
        )
        return event

    def approve(
        self,
        project_id: str,
        model_key: str,
        review_id: str,
        *,
        actor: str,
        note: str | None = None,
    ) -> dict[str, Any]:
        """Promote a reviewed candidate to the new accepted baseline."""
        return self._append_event(
            project_id,
            {
                "event": "approval",
                "model_key": model_key,
                "actor": actor,
                "review_id": review_id,
                "note": note,
            },
        )

    def reject(
        self,
        project_id: str,
        model_key: str,
        review_id: str,
        *,
        actor: str,
        note: str | None = None,
    ) -> dict[str, Any]:
        """Record rejection of a reviewed candidate; baseline is unchanged."""
        return self._append_event(
            project_id,
            {
                "event": "rejection",
                "model_key": model_key,
                "actor": actor,
                "review_id": review_id,
                "note": note,
            },
        )

    # ----- history -----------------------------------------------------------

    def history(self, project_id: str, model_key: str | None = None) -> list[dict[str, Any]]:
        """Return the append-only event log, optionally filtered by model_key."""
        _validate_id(project_id, "project_id")
        if model_key is not None:
            _validate_id(model_key, "model_key")
        path = self._history_path(project_id)
        if not path.is_file():
            return []
        events: list[dict[str, Any]] = []
        with open(path, encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                event = json.loads(line)
                if model_key is None or event.get("model_key") == model_key:
                    events.append(event)
        return events

    # ----- internals ---------------------------------------------------------

    def _project_dir(self, project_id: str) -> Path:
        _validate_id(project_id, "project_id")
        return self.root / "projects" / project_id

    def _history_path(self, project_id: str) -> Path:
        return self._project_dir(project_id) / "history.jsonl"

    def _baseline_path(self, project_id: str, model_key: str) -> Path:
        return self._project_dir(project_id) / "baselines" / f"{model_key}.json"

    def _artifact_path(self, project_id: str, sha256: str) -> Path:
        return self._project_dir(project_id) / "artifacts" / f"{sha256}.ifc"

    def _ingest_artifact(self, project_id: str, ifc_path: str | Path) -> dict[str, Any]:
        src = Path(ifc_path)
        if not src.is_file():
            raise StoreError(f"IFC file not found: {ifc_path}")
        with tempfile.TemporaryDirectory(dir=self._project_dir(project_id)) as tmp:
            snapshot = Path(tmp) / src.name
            shutil.copyfile(src, snapshot)
            schema = open_ifc(str(snapshot)).schema
            sha256 = _file_sha256(snapshot)
            dest = self._artifact_path(project_id, sha256)
            if not dest.exists():
                os.replace(snapshot, dest)
        return {
            "sha256": sha256,
            "schema": schema,
            "size_bytes": dest.stat().st_size,
        }

    def _append_event(self, project_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        model_key = _validate_id(payload["model_key"], "model_key")
        with _project_lock(self._project_dir(project_id)):
            history = self.history(project_id)
            if payload["event"] in ("approval", "rejection"):
                review_id = payload["review_id"]
                review = next((e for e in history if e["id"] == review_id), None)
                if not review or review["event"] != "review" or review["model_key"] != model_key:
                    raise UnknownReviewError(f"No review {review_id} for {project_id}/{model_key}.")
                if any(e.get("review_id") == review_id for e in history):
                    raise StoreError(f"Review {review_id} already has a decision.")
                if payload["event"] == "approval":
                    head = self.current_baseline(project_id, model_key)
                    if not head or head["artifact"]["sha256"] != review["baseline_artifact"]["sha256"]:
                        raise StoreError(f"Baseline changed since {review_id}; review the candidate again.")
                payload["artifact"] = review["candidate_artifact"]

            event = {"id": f"evt-{len(history) + 1:06d}", "at": self._clock(), **payload}
            with open(self._history_path(project_id), "a", encoding="utf-8") as handle:
                handle.write(json.dumps(event, sort_keys=True) + "\n")
            if event["event"] in ("baseline_set", "approval"):
                self._write_baseline_pointer(project_id, event)
            return event

    def _write_baseline_pointer(self, project_id: str, event: dict[str, Any]) -> None:
        model_key = event["model_key"]
        pointer = {
            "model_key": model_key,
            "artifact": event["artifact"],
            "approved_by": event["actor"],
            "approved_at": event["at"],
            "approval_event_id": event["id"],
            "established_event_id": event["id"],
        }
        path = self._baseline_path(project_id, model_key)
        path.parent.mkdir(parents=True, exist_ok=True)
        _write_json(path, pointer)


def _stats_summary(report: dict[str, Any]) -> dict[str, Any]:
    stats = report.get("stats") or {}
    keys = (
        "added",
        "deleted",
        "modified",
        "unchanged",
        "old_signatures",
        "new_signatures",
    )
    return {key: stats.get(key) for key in keys if key in stats}


def _read_json(path: Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        staged = Path(tmp) / path.name
        staged.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(staged, path)
