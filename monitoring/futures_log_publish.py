"""Publish allow-listed Futures logs and consistent SQLite snapshots as files."""
from __future__ import annotations

import os
import re
import sqlite3
import subprocess
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from monitoring.jsonl_formatter import _redact_message

REPOSITORY_FULL_NAME = "Fedor-Sumkin/Piluitus"
PUBLISH_BRANCH = "futures"
MAX_LOG_SEGMENTS_PER_STREAM = 4
MAX_LOG_FILE_BYTES = 10 * 1024 * 1024
MAX_SQLITE_FILE_BYTES = 25 * 1024 * 1024
MAX_RESEARCH_SHARDS = 8
MAX_PUBLISH_BYTES = 80 * 1024 * 1024

_SECRET_ENV_NAME = re.compile(
    r"(?i)(?:TOKEN|PASSWORD|SECRET|API_KEY|PRIVATE_KEY|ACCOUNT_ID)"
)
_STREAM_PATTERNS = {
    "futures": re.compile(r"^futures(?:_part\d+)?\.log$"),
    "diagnostics": re.compile(r"^diagnostics(?:_part\d+)?\.jsonl$"),
}
_RESEARCH_DATABASE = re.compile(r"^research_\d{6}\.sqlite3$")
_PUBLISHABLE_NAME = re.compile(
    r"^(?:futures(?:_part\d+)?\.log|diagnostics(?:_part\d+)?\.jsonl|"
    r"research(?:_\d{6})?\.sqlite3|volume_diagnostics\.sqlite3)$"
)
_OLD_ARCHIVE_NAME = re.compile(r"^futures_diagnostics_\d{8}T\d{12}Z\.zip$")
_PUBLISH_LOCK = threading.Lock()


class FuturesLogPublishError(RuntimeError):
    """Sanitized operator-facing failure for a diagnostic publication action."""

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
        r'(?i)("(?:account[_ -]?id|client[_ -]?id|accountId|clientId)"\s*:\s*)\"[^\"]*\"',
        r'\1"<REDACTED>"',
        safe,
    )
    for secret in secrets if secrets is not None else _known_secrets():
        safe = safe.replace(secret, "<REDACTED>")
    return safe


def _log_candidates(log_dir: Path) -> list[Path]:
    if not log_dir.is_dir():
        return []
    selected: list[tuple[int, Path]] = []
    for pattern in _STREAM_PATTERNS.values():
        candidates: list[tuple[int, Path]] = []
        for candidate in log_dir.iterdir():
            if candidate.is_symlink() or not candidate.is_file():
                continue
            if not pattern.fullmatch(candidate.name):
                continue
            try:
                stat = candidate.stat()
            except OSError:
                continue
            if 0 < stat.st_size <= MAX_LOG_FILE_BYTES:
                candidates.append((stat.st_mtime_ns, candidate))
        candidates.sort(key=lambda item: (item[0], item[1].name), reverse=True)
        selected.extend(candidates[:MAX_LOG_SEGMENTS_PER_STREAM])
    selected.sort(key=lambda item: (item[0], item[1].name), reverse=True)
    return [path for _, path in selected]


def _snapshot_log_payloads(log_dir: Path) -> list[tuple[Path, bytes, int, str]]:
    """Read allow-listed text logs while excluding concurrent handler writes."""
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

        snapshots = []
        for path in _log_candidates(log_dir):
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


def _sqlite_candidates(log_dir: Path) -> list[Path]:
    """Return only the volume database and bounded Research journal shards."""
    if not log_dir.is_dir():
        return []
    candidates: list[Path] = []
    volume_database = log_dir / "volume_diagnostics.sqlite3"
    if volume_database.is_file() and not volume_database.is_symlink():
        candidates.append(volume_database)

    research = []
    for candidate in log_dir.iterdir():
        if (
            candidate.is_symlink()
            or not candidate.is_file()
            or not _RESEARCH_DATABASE.fullmatch(candidate.name)
        ):
            continue
        try:
            stat = candidate.stat()
        except OSError:
            continue
        if 0 < stat.st_size <= MAX_SQLITE_FILE_BYTES:
            research.append((stat.st_mtime_ns, candidate))
    research.sort(key=lambda item: (item[0], item[1].name), reverse=True)
    candidates.extend(path for _, path in research[:MAX_RESEARCH_SHARDS])

    # Include the legacy unsplit journal only when it is present. Never include
    # paper_state.sqlite3, arbitrary *.sqlite3 files, or SQLite sidecars.
    legacy = log_dir / "research.sqlite3"
    if legacy.is_file() and not legacy.is_symlink():
        try:
            if 0 < legacy.stat().st_size <= MAX_SQLITE_FILE_BYTES:
                candidates.append(legacy)
        except OSError:
            pass
    return candidates


def _snapshot_sqlite_database(source: Path, destination: Path) -> int:
    """Create a transactionally consistent standalone SQLite backup.

    SQLite's backup API reads committed pages including committed WAL content;
    it does not copy transient -wal/-shm files or interrupt the running writer.
    """
    if source.is_symlink() or not source.is_file():
        raise FuturesLogPublishError("FUTURES_SQLITE_SOURCE_UNAVAILABLE", detail=source.name)
    try:
        source_size = source.stat().st_size
    except OSError as exc:
        raise FuturesLogPublishError(
            "FUTURES_SQLITE_READ_FAILED", detail=source.name
        ) from exc
    if source_size <= 0 or source_size > MAX_SQLITE_FILE_BYTES:
        raise FuturesLogPublishError(
            "FUTURES_SQLITE_SIZE_LIMIT",
            detail=f"{source.name} exceeds {MAX_SQLITE_FILE_BYTES // (1024 * 1024)} MiB",
        )

    destination.unlink(missing_ok=True)
    source_connection = None
    target_connection = None
    try:
        source_uri = source.resolve().as_uri() + "?mode=ro"
        source_connection = sqlite3.connect(
            source_uri, uri=True, timeout=15.0
        )
        target_connection = sqlite3.connect(str(destination), timeout=15.0)
        source_connection.backup(target_connection, pages=256, sleep=0.01)
        target_connection.commit()
        check = target_connection.execute("PRAGMA quick_check").fetchone()
        if not check or str(check[0]).lower() != "ok":
            raise sqlite3.DatabaseError("SQLite snapshot integrity check failed")
    except (OSError, sqlite3.Error) as exc:
        destination.unlink(missing_ok=True)
        raise FuturesLogPublishError(
            "FUTURES_SQLITE_SNAPSHOT_FAILED",
            detail=f"{source.name}: {type(exc).__name__}",
        ) from exc
    finally:
        if target_connection is not None:
            target_connection.close()
        if source_connection is not None:
            source_connection.close()

    size = destination.stat().st_size
    if size <= 0 or size > MAX_SQLITE_FILE_BYTES:
        destination.unlink(missing_ok=True)
        raise FuturesLogPublishError(
            "FUTURES_SQLITE_SIZE_LIMIT", detail=destination.name
        )
    return size


def build_futures_log_files(
    repo_root: str | Path | None = None,
) -> dict[str, Any]:
    """Write sanitized text logs and SQLite backup snapshots as separate files."""
    root = Path(repo_root).resolve() if repo_root is not None else Path(__file__).resolve().parents[1]
    log_dir = root / "logs" / "futures"
    output_dir = root / "test-logs"
    known_secrets = _known_secrets()
    raw_logs = _snapshot_log_payloads(log_dir)
    databases = _sqlite_candidates(log_dir)
    if not raw_logs and not databases:
        raise FuturesLogPublishError("NO_FUTURES_DIAGNOSTIC_FILES")

    output_dir.mkdir(parents=True, exist_ok=True)
    created_paths: list[Path] = []
    files: list[str] = []
    total_bytes = 0
    try:
        for source, raw, _, _ in raw_logs:
            decoded = raw.decode("utf-8", errors="replace")
            redacted = "\n".join(
                redact_log_text(line, secrets=known_secrets)
                for line in decoded.splitlines()
            )
            if decoded.endswith(("\n", "\r")):
                redacted += "\n"
            content = redacted.encode("utf-8")
            if len(content) > MAX_LOG_FILE_BYTES:
                raise FuturesLogPublishError(
                    "FUTURES_LOG_SIZE_LIMIT", detail=source.name
                )
            destination = output_dir / source.name
            destination.write_bytes(content)
            created_paths.append(destination)
            files.append(destination.name)
            total_bytes += len(content)

        for source in databases:
            destination = output_dir / source.name
            size = _snapshot_sqlite_database(source, destination)
            created_paths.append(destination)
            files.append(destination.name)
            total_bytes += size

        if total_bytes > MAX_PUBLISH_BYTES:
            raise FuturesLogPublishError(
                "FUTURES_DIAGNOSTIC_TOTAL_SIZE_LIMIT",
                detail=f"{total_bytes // (1024 * 1024)} MiB exceeds {MAX_PUBLISH_BYTES // (1024 * 1024)} MiB",
            )
    except Exception:
        for path in created_paths:
            path.unlink(missing_ok=True)
        raise

    return {
        "files": sorted(files),
        "files_count": len(files),
        "total_bytes": total_bytes,
        "paths": [output_dir / name for name in sorted(files)],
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


def _is_diagnostic_repo_path(value: str) -> bool:
    normalized = str(value).replace("\\", "/")
    if not normalized.startswith("test-logs/"):
        return False
    name = normalized.removeprefix("test-logs/")
    return bool(_PUBLISHABLE_NAME.fullmatch(name) or _OLD_ARCHIVE_NAME.fullmatch(name))


def _validate_publish_worktree(root: Path) -> None:
    """Allow unrelated unstaged edits while protecting the upload/index scope.

    The publisher creates its own commit, so pre-staged user changes must be
    rejected. Unstaged edits elsewhere in the repository are safe because this
    uploader stages exact test-logs paths only. Local changes under test-logs
    are rejected to avoid overwriting operator-managed diagnostic files.
    """
    staged = _git(root, "diff", "--cached", "--name-only")
    if staged:
        raise FuturesLogPublishError(
            "GIT_INDEX_DIRTY",
            detail="сначала создайте отдельный коммит или снимите пользовательские изменения из индекса",
        )

    diagnostic_changes = _git(
        root,
        "status",
        "--porcelain",
        "--untracked-files=normal",
        "--",
        "test-logs",
    )
    if diagnostic_changes:
        raise FuturesLogPublishError(
            "GIT_DIAGNOSTIC_DIRECTORY_DIRTY",
            detail="проверьте локальные изменения в test-logs перед отправкой",
        )


def publish_futures_logs_to_git(
    repo_root: str | Path | None = None,
) -> dict[str, Any]:
    """Commit and push individually allow-listed logs and SQLite snapshots.

    The operation refuses pre-staged changes, local changes under test-logs,
    a non-Futures branch, unexpected origin, missing author identity, or a local
    branch that is not exactly up to date. Unstaged edits elsewhere are preserved.
    It stages only uploader-created files and its own stale diagnostics.
    """
    if not _PUBLISH_LOCK.acquire(blocking=False):
        raise FuturesLogPublishError("LOG_UPLOAD_ALREADY_RUNNING")
    root = Path(repo_root).resolve() if repo_root is not None else Path(__file__).resolve().parents[1]
    bundle: dict[str, Any] | None = None
    touched_paths: list[str] = []
    committed = False
    try:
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

        _validate_publish_worktree(root)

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

        bundle = build_futures_log_files(root)
        new_paths = [
            path.relative_to(root).as_posix()
            for path in bundle["paths"]
        ]
        tracked = _git(root, "ls-files", "--", "test-logs").splitlines()
        stale_paths = sorted(
            path for path in tracked
            if _is_diagnostic_repo_path(path) and path not in new_paths
        )
        touched_paths = sorted(set(new_paths + stale_paths))

        if new_paths:
            _git(root, "add", "--force", "--", *new_paths)
        for stale_path in stale_paths:
            _git(root, "rm", "--", stale_path)

        staged = sorted(_git(root, "diff", "--cached", "--name-only").splitlines())
        expected_staged = sorted(set(new_paths + stale_paths))
        if staged != expected_staged:
            raise FuturesLogPublishError("GIT_STAGING_SCOPE_MISMATCH")

        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        _git(
            root,
            "commit",
            "-m",
            f"Add Futures diagnostic files {stamp}",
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
            "files": bundle["files"],
            "files_count": bundle["files_count"],
            "total_bytes": bundle["total_bytes"],
        }
    except FuturesLogPublishError:
        if not committed and touched_paths:
            try:
                _git(root, "restore", "--worktree", "--staged", "--", *touched_paths)
            except Exception:
                pass
        if not committed and bundle is not None:
            for path in bundle.get("paths", []):
                try:
                    Path(path).unlink(missing_ok=True)
                except OSError:
                    pass
        raise
    finally:
        _PUBLISH_LOCK.release()
