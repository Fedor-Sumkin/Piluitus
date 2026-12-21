"""Safely package and publish only Futures operational log files to GitHub."""
from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import threading
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from monitoring.jsonl_formatter import _redact_message

REPOSITORY_FULL_NAME = "Fedor-Sumkin/Piluitus"
PUBLISH_BRANCH = "futures"
MAX_LOG_SEGMENTS_PER_STREAM = 4
MAX_LOG_FILE_BYTES = 10 * 1024 * 1024
MAX_BUNDLE_INPUT_BYTES = 40 * 1024 * 1024
MAX_ARCHIVE_BYTES = 45 * 1024 * 1024
MAX_RETAINED_ARCHIVES = 5

_SECRET_ENV_NAME = re.compile(
    r"(?i)(?:TOKEN|PASSWORD|SECRET|API_KEY|PRIVATE_KEY|ACCOUNT_ID)"
)
_STREAM_PATTERNS = {
    "futures": re.compile(r"^futures(?:_part\d+)?\.log$"),
    "diagnostics": re.compile(r"^diagnostics(?:_part\d+)?\.jsonl$"),
}
_PUBLISH_LOCK = threading.Lock()


class FuturesLogPublishError(RuntimeError):
    """Sanitized operator-facing failure for a log publication action."""

    def __init__(
        self,
        code: str,
        *,
        detail: str | None = None,
        commit_sha: str | None = None,
    ) -> None:
        self.code = str(code)
        self.detail = str(detail or "").strip()
        self.commit_sha = str(commit_sha or "").strip() or None
        message = self.code
        if self.commit_sha:
            message += f" · commit {self.commit_sha[:7]}"
        if self.detail:
            message += f" · {self.detail[:500]}"
        super().__init__(message)

    @property
    def public_message(self) -> str:
        return str(self)


def _known_secrets() -> tuple[str, ...]:
    values = [
        value for name, value in os.environ.items()
        if _SECRET_ENV_NAME.search(name) and isinstance(value, str) and len(value) >= 6
    ]
    for name in ("GH_TOKEN", "GITHUB_TOKEN", "CODEX_GITHUB_TOKEN"):
        value = os.environ.get(name, "")
        if len(value) >= 6:
            values.append(value)
    # FINAM_ACCOUNT_ID may intentionally live in settings.json rather than env.
    try:
        from config import get_setting
        configured_account = str(get_setting("FINAM_ACCOUNT_ID", "") or "").strip()
        if len(configured_account) >= 3:
            values.append(configured_account)
    except Exception:
        pass
    return tuple(sorted(set(values), key=len, reverse=True))


def redact_log_text(value: str, *, secrets: tuple[str, ...] | None = None) -> str:
    """Redact secret assignments, account identifiers, paths and exact secrets."""
    safe = _redact_message(str(value))
    safe = re.sub(
        r"(?i)(\b(?:account[_ -]?id|client[_ -]?id)\s*[=:]\s*)(?:\"[^\"]*\"|[^\s,;]+)",
        r"\1<REDACTED>",
        safe,
    )
    safe = re.sub(
        r'(?i)("(?:account[_ -]?id|client[_ -]?id|accountId|clientId)"\s*:\s*)"[^"]*"',
        r'\1"<REDACTED>"',
        safe,
    )
    for secret in secrets if secrets is not None else _known_secrets():
        safe = safe.replace(secret, "<REDACTED>")
    return safe


def _snapshot_log_payloads(log_dir: Path) -> list[tuple[Path, bytes, int, str]]:
    """Read allow-listed log files while excluding concurrent handler writes."""
    import logging

    handlers = [
        handler for handler in logging.getLogger().handlers
        if getattr(handler, "_piluitus_futures_handler", False)
        and isinstance(getattr(handler, "baseFilename", None), str)
    ]
    acquired = []
    try:
        for handler in handlers:
            handler.acquire()
            acquired.append(handler)
        for handler in handlers:
            try:
                handler.flush()
            except (OSError, ValueError):
                continue

        candidates = _log_candidates(log_dir)
        snapshots = []
        for path in candidates:
            try:
                raw = path.read_bytes()
                stat = path.stat()
            except OSError as exc:
                raise FuturesLogPublishError(
                    "FUTURES_LOG_READ_FAILED",
                    detail=type(exc).__name__,
                ) from exc
            if len(raw) > MAX_LOG_FILE_BYTES:
                continue
            modified_at = datetime.fromtimestamp(
                stat.st_mtime, timezone.utc
            ).isoformat(timespec="seconds").replace("+00:00", "Z")
            snapshots.append((path, raw, len(raw), modified_at))
        return snapshots
    finally:
        for handler in reversed(acquired):
            handler.release()


def _log_candidates(log_dir: Path) -> list[Path]:
    if not log_dir.is_dir():
        raise FuturesLogPublishError("FUTURES_LOG_DIRECTORY_MISSING")
    selected: list[tuple[int, Path]] = []
    for pattern in _STREAM_PATTERNS.values():
        candidates = []
        for candidate in log_dir.iterdir():
            if candidate.is_symlink() or not candidate.is_file():
                continue
            if not pattern.fullmatch(candidate.name):
                continue
            try:
                stat = candidate.stat()
            except OSError:
                continue
            if stat.st_size <= 0 or stat.st_size > MAX_LOG_FILE_BYTES:
                continue
            candidates.append((stat.st_mtime_ns, candidate))
        candidates.sort(key=lambda item: (item[0], item[1].name), reverse=True)
        selected.extend(candidates[:MAX_LOG_SEGMENTS_PER_STREAM])

    # Pick the newest segments across both streams first if the total cap applies.
    selected.sort(key=lambda item: (item[0], item[1].name), reverse=True)
    if not selected:
        raise FuturesLogPublishError("NO_FUTURES_LOG_FILES")
    return [path for _, path in selected]


def build_futures_log_archive(
    repo_root: str | Path | None = None,
    *,
    created_at: datetime | None = None,
) -> dict[str, Any]:
    """Create a redacted ZIP of allow-listed log streams; never includes SQLite."""
    root = Path(repo_root).resolve() if repo_root is not None else Path(__file__).resolve().parents[1]
    log_dir = root / "logs" / "futures"
    output_dir = root / "test-logs"
    known_secrets = _known_secrets()
    raw_snapshots = _snapshot_log_payloads(log_dir)

    payloads: list[tuple[Path, bytes, int, str]] = []
    total_input_bytes = 0
    for path, raw, original_size, modified_at in raw_snapshots:
        total_input_bytes += original_size
        if total_input_bytes > MAX_BUNDLE_INPUT_BYTES:
            total_input_bytes -= original_size
            continue
        decoded = raw.decode("utf-8", errors="replace")
        redacted = "\n".join(
            redact_log_text(line, secrets=known_secrets)
            for line in decoded.splitlines()
        )
        if decoded.endswith(("\n", "\r")):
            redacted += "\n"
        sanitized = redacted.encode("utf-8")
        payloads.append((path, sanitized, original_size, modified_at))

    if not payloads:
        raise FuturesLogPublishError("NO_FUTURES_LOG_FILES")

    timestamp = created_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("created_at must be timezone-aware")
    stamp = timestamp.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    output_dir.mkdir(parents=True, exist_ok=True)
    archive_path = output_dir / f"futures_diagnostics_{stamp}.zip"

    manifest_files = []
    for path, content, original_size, modified_at in payloads:
        manifest_files.append({
            "name": path.name,
            "original_size_bytes": original_size,
            "archived_size_bytes": len(content),
            "modified_at": modified_at,
            "sha256": hashlib.sha256(content).hexdigest(),
        })
    manifest = {
        "schema_version": 1,
        "created_at": timestamp.astimezone(timezone.utc).isoformat(
            timespec="seconds"
        ).replace("+00:00", "Z"),
        "repository": REPOSITORY_FULL_NAME,
        "branch": PUBLISH_BRANCH,
        "contents": "Redacted Futures operational text logs only.",
        "excluded": [
            "SQLite databases and WAL/SHM files",
            "PAPER account state and execution ledger",
            "environment files and settings",
            "raw market-data databases",
        ],
        "files": manifest_files,
    }

    try:
        with zipfile.ZipFile(
            archive_path,
            mode="w",
            compression=zipfile.ZIP_DEFLATED,
            compresslevel=6,
        ) as archive:
            archive.writestr(
                "manifest.json",
                json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            )
            for path, content, _, _ in payloads:
                archive.writestr(f"logs/futures/{path.name}", content)
    except OSError as exc:
        archive_path.unlink(missing_ok=True)
        raise FuturesLogPublishError(
            "FUTURES_LOG_ARCHIVE_FAILED",
            detail=type(exc).__name__,
        ) from exc

    archive_size = archive_path.stat().st_size
    if archive_size > MAX_ARCHIVE_BYTES:
        archive_path.unlink(missing_ok=True)
        raise FuturesLogPublishError("FUTURES_LOG_ARCHIVE_TOO_LARGE")

    return {
        "path": archive_path,
        "archive": archive_path.name,
        "files_count": len(payloads),
        "files": [item["name"] for item in manifest_files],
        "input_bytes": total_input_bytes,
        "archive_bytes": archive_size,
    }


def _expected_origin(remote_url: str) -> bool:
    raw = str(remote_url or "").strip()
    if not raw:
        return False
    if raw.startswith("git@github.com:"):
        repository = raw[len("git@github.com:"):]
    else:
        parsed = urlparse(raw)
        if parsed.hostname != "github.com":
            return False
        repository = parsed.path.lstrip("/")
    repository = repository.removesuffix(".git").strip("/").lower()
    return repository == REPOSITORY_FULL_NAME.lower()


def _git(
    root: Path,
    *arguments: str,
    timeout: int = 30,
) -> str:
    env = os.environ.copy()
    env["GIT_TERMINAL_PROMPT"] = "0"
    try:
        result = subprocess.run(
            ["git", *arguments],
            cwd=str(root),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
        )
    except FileNotFoundError as exc:
        raise FuturesLogPublishError("GIT_EXECUTABLE_NOT_FOUND") from exc
    except subprocess.TimeoutExpired as exc:
        raise FuturesLogPublishError("GIT_COMMAND_TIMEOUT") from exc
    if result.returncode != 0:
        detail = redact_log_text(
            result.stderr or result.stdout or "",
            secrets=_known_secrets(),
        )
        raise FuturesLogPublishError(
            f"GIT_{arguments[0].upper()}_FAILED",
            detail=detail[:400],
        )
    return (result.stdout or "").strip()


def publish_futures_logs_to_git(
    repo_root: str | Path | None = None,
) -> dict[str, Any]:
    """Commit and push one sanitized log archive to the configured Futures branch.

    The operation refuses a dirty worktree, non-Futures branch, unexpected origin,
    missing author identity, or local branch that is not exactly up to date.
    It stages exactly one new archive plus pruning of old archives from this
    uploader, and never invokes git add -A.
    """
    if not _PUBLISH_LOCK.acquire(blocking=False):
        raise FuturesLogPublishError("LOG_UPLOAD_ALREADY_RUNNING")
    archive_path: Path | None = None
    committed = False
    try:
        root = Path(repo_root).resolve() if repo_root is not None else Path(__file__).resolve().parents[1]
        top_level = Path(_git(root, "rev-parse", "--show-toplevel")).resolve()
        if top_level != root:
            raise FuturesLogPublishError("GIT_REPOSITORY_ROOT_MISMATCH")

        branch = _git(root, "branch", "--show-current")
        if branch != PUBLISH_BRANCH:
            raise FuturesLogPublishError("GIT_BRANCH_NOT_FUTURES")

        remote = _git(root, "remote", "get-url", "origin")
        if not _expected_origin(remote):
            raise FuturesLogPublishError("GIT_ORIGIN_NOT_PILUITUS")

        try:
            author_name = _git(root, "config", "--get", "user.name")
            author_email = _git(root, "config", "--get", "user.email")
        except FuturesLogPublishError as exc:
            if exc.code != "GIT_CONFIG_FAILED":
                raise
            raise FuturesLogPublishError(
                "GIT_COMMIT_IDENTITY_MISSING",
                detail="задайте git config user.name и git config user.email",
            ) from exc
        if not author_name or not author_email:
            raise FuturesLogPublishError(
                "GIT_COMMIT_IDENTITY_MISSING",
                detail="задайте git config user.name и git config user.email",
            )

        if _git(root, "status", "--porcelain", "--untracked-files=normal"):
            raise FuturesLogPublishError(
                "GIT_WORKTREE_DIRTY",
                detail="сначала сохраните или уберите незакоммиченные изменения",
            )

        _git(
            root,
            "fetch",
            "--quiet",
            "origin",
            f"refs/heads/{PUBLISH_BRANCH}:refs/remotes/origin/{PUBLISH_BRANCH}",
            timeout=45,
        )
        local_head = _git(root, "rev-parse", "HEAD")
        remote_head = _git(root, "rev-parse", f"origin/{PUBLISH_BRANCH}")
        if local_head != remote_head:
            raise FuturesLogPublishError(
                "GIT_BRANCH_NOT_UP_TO_DATE",
                detail="обновите futures через git pull --ff-only origin futures",
            )

        bundle = build_futures_log_archive(root)
        archive_path = Path(bundle["path"])
        relative_archive = archive_path.relative_to(root).as_posix()

        tracked_archives = _git(
            root, "ls-files", "--", "test-logs/futures_diagnostics_*.zip"
        ).splitlines()
        tracked_archives = [
            item for item in tracked_archives
            if re.fullmatch(r"test-logs/futures_diagnostics_\d{8}T\d{12}Z\.zip", item)
        ]
        all_archives = sorted(set(tracked_archives + [relative_archive]))
        archives_to_remove = all_archives[:-MAX_RETAINED_ARCHIVES]

        _git(root, "add", "--force", "--", relative_archive)
        for old_archive in archives_to_remove:
            _git(root, "rm", "--", old_archive)

        staged = sorted(_git(root, "diff", "--cached", "--name-only").splitlines())
        expected_staged = sorted([relative_archive, *archives_to_remove])
        if staged != expected_staged:
            raise FuturesLogPublishError("GIT_STAGING_SCOPE_MISMATCH")

        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        _git(
            root,
            "commit",
            "-m",
            f"Add Futures diagnostic logs {stamp}",
            timeout=45,
        )
        committed = True
        commit_sha = _git(root, "rev-parse", "HEAD")

        try:
            _git(
                root,
                "push",
                "origin",
                f"HEAD:refs/heads/{PUBLISH_BRANCH}",
                timeout=120,
            )
        except FuturesLogPublishError as exc:
            raise FuturesLogPublishError(
                "GIT_PUSH_FAILED",
                detail=f"{exc.detail or 'проверьте GitHub-аутентификацию'}; локальный коммит {commit_sha[:7]} создан",
                commit_sha=commit_sha,
            ) from exc

        return {
            "status": "PUBLISHED",
            "commit_sha": commit_sha,
            "archive": archive_path.name,
            "files_count": bundle["files_count"],
            "files": bundle["files"],
            "archive_bytes": bundle["archive_bytes"],
            "retained_archive_limit": MAX_RETAINED_ARCHIVES,
        }
    except FuturesLogPublishError:
        if archive_path is not None and not committed:
            try:
                _git(root, "restore", "--worktree", "--staged", "--", "test-logs")
            except Exception:
                pass
            try:
                archive_path.unlink(missing_ok=True)
            except OSError:
                pass
        raise
    finally:
        _PUBLISH_LOCK.release()
