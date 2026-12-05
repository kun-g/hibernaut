from __future__ import annotations

import asyncio
import json
import logging
import re
import urllib.parse
from collections.abc import Mapping, Sequence
from typing import Any, Protocol, cast

from agent_runtime.adapters.channels.gdrive_attachments import (
    DriveAttachmentStore,
    FetchedAttachment,
    render_attachment_section,
    split_attachment_refs,
)
from agent_runtime.adapters.gdrive_contract import (
    ATTACHMENTS_FOLDER_NAME,
    DriveClientProtocol,
    DriveDownload,
    DriveFileMeta,
    DriveQueueFolders,
    resolve_queue_folders,
)
from agent_runtime.core.models import FORWARD_SOURCE, Emit, Event, Suspend, utc_now_iso
from agent_runtime.core.ports import ChannelPort, SessionStorePort
from agent_runtime.engine.attempts import ATTEMPT_NOTES_KEY
from agent_runtime.engine.base_ref import BASE_REF_KEY, base_ref_problem
from agent_runtime.engine.handler import EventHandler, IngestResult
from agent_runtime.engine.worker import RunReport

_GOOGLE_DOC_MIME = "application/vnd.google-apps.document"
_GDRIVE_KEY_PREFIX = "gdrive:"
_SOURCE = "gdrive:task"


TASK_META_KEYS = ("scope", "agent_id", "executor_id", "priority", "title", "activities", "tags", "base_ref", "attachments",
                  ATTEMPT_NOTES_KEY)
# A thematic break: ---, ***, ___ (spaced or longer, such as the underscore rule a Google Doc exports as text).
_RULE = re.compile(r"^\s{0,3}([-*_])(?:\s*\1){2,}\s*$")
_SETEXT_EQ = re.compile(r"^\s{0,3}=+\s*$")
_ATX_PREFIX = re.compile(r"^#{1,6}\s+")
_MD_ESCAPE = re.compile(r"\\([!-/:-@\[-`{-~])")
_ANY_KEY_LINE = re.compile(r"^([A-Za-z_][A-Za-z0-9_-]*)\s*:(.*)$")
# Unknown keys require whitespace or end of line after the colon, so `proj:x` and URLs stay values.
_JOINED_KEY = re.compile(r"(?<!\S)(?:(" + "|".join(TASK_META_KEYS) + r")\s*:|([A-Za-z_][A-Za-z0-9_-]*):(?=\s|$))")
# Free text, where `word: ` is prose: only a known key ends it.
_FREE_TEXT_KEYS = frozenset({"title"})
# `attachments:` with no value may be followed by a YAML block list, one `- item` per line (`*` in a Google export).
_OPENS_LIST = re.compile(r"(?:^|\s)attachments\s*:\s*$")
_LIST_ITEM = re.compile(r"^[-*+]\s+(\S.*)$")


def _unquote(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1]
    return value


def _inline_list(items: list[str]) -> str:
    # The block list becomes `[a, "b, c"]`, the inline spelling split_attachment_refs reads.
    quoted: list[str] = []
    for item in items:
        if "," in item and not (len(item) >= 2 and item[0] == item[-1] and item[0] in "'\""):
            item = f"'{item}'" if '"' in item else f'"{item}"'
        quoted.append(item)
    return "[" + ", ".join(quoted) + "]"


class _ListCollector:
    def __init__(self, meta: dict[str, str]) -> None:
        self._meta = meta
        self._items: list[str] | None = None

    def take(self, content: str) -> bool:
        match = _LIST_ITEM.match(content)
        if self._items is None or match is None:
            return False
        self._items.append(match.group(1))
        return True

    def after_key_line(self, content: str) -> None:
        self.flush()
        self._items = [] if _OPENS_LIST.search(content) else None

    def flush(self) -> None:
        if self._items:
            self._meta["attachments"] = _inline_list(self._items)
        self._items = None


def _is_rule(line: str) -> bool:
    # Google's Markdown export writes the rule as `\---` (or `\_\_\_`), escaped like any other punctuation.
    return _RULE.match(_MD_ESCAPE.sub(r"\1", line)) is not None


def _metadata_source(line: str) -> str:
    return _ATX_PREFIX.sub("", line.lstrip())


def _metadata_text(line: str) -> str:
    # Google's Markdown export turns metadata lines into headings and escapes punctuation such as executor\_id.
    return _MD_ESCAPE.sub(r"\1", _metadata_source(line).rstrip().rstrip("#").rstrip())


def _body_suffix(line: str, offset: int) -> str:
    # The split point is in unescaped metadata, but the body must keep its original Markdown.
    source = _metadata_source(line)
    for escape in _MD_ESCAPE.finditer(source):
        if escape.start() >= offset:
            break
        offset += 1
    return source[offset:].lstrip()


def _split_known_keys(text: str, dropped: list[str], *, unclosed: bool = False) -> tuple[dict[str, str], int | None]:
    field = _JOINED_KEY.match(text)
    if field is None or (field.group(2) and not unclosed):
        return {}, None
    pairs: dict[str, str] = {}
    unknown: list[str] = []
    while field is not None:
        known = field.group(1)
        if not known and unclosed and pairs:
            dropped.extend(unknown)
            dropped.append(field.group(2))
            return pairs, field.end()
        start = field.end()
        while start < len(text) and text[start].isspace():
            start += 1
        search_from = start
        if text[start:start + 1] in ("'", '"'):
            close = text.find(text[start], start + 1)
            if close != -1:
                search_from = close + 1
        nxt = None
        for candidate in _JOINED_KEY.finditer(text, search_from):
            next_known = candidate.group(1)
            if next_known and (next_known == known or next_known in pairs):
                continue
            if not next_known and known in _FREE_TEXT_KEYS:
                continue
            nxt = candidate
            break
        if known:
            pairs[known] = _unquote(text[start:nxt.start() if nxt else len(text)])
        else:
            unknown.append(field.group(2))
        field = nxt
    # An unknown-only line in an unclosed block belongs to the body, including its keys.
    if pairs:
        dropped.extend(unknown)
    return pairs, None


def parse_task_markdown(raw_text: str, dropped: list[str] | None = None) -> tuple[dict[str, str], str]:
    # Frontmatter opens with a rule. Closed by a second rule (or a setext underline) it is read as before, any
    # `key: value` included. In an unclosed Google Doc export, a key line must contain a known field.
    # The first other line starts the body.
    text = raw_text.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n")
    lines = text.split("\n")
    start = next((i for i, ln in enumerate(lines) if ln.strip()), len(lines))
    if start == len(lines) or not _is_rule(lines[start]):
        return {}, text.strip()

    close: int | None = None
    in_list = False
    for idx in range(start + 1, len(lines)):
        line = lines[idx].strip()
        if _is_rule(line) or _SETEXT_EQ.match(_MD_ESCAPE.sub(r"\1", line)):
            close = idx
            break
        if not line:
            continue
        content = _metadata_text(line)
        if in_list and _LIST_ITEM.match(content):
            continue
        if not line.startswith("#") and not _ANY_KEY_LINE.match(content):
            break
        in_list = _OPENS_LIST.search(content) is not None

    meta: dict[str, str] = {}
    block_list = _ListCollector(meta)
    dropped = [] if dropped is None else dropped
    if close is not None:
        for line in lines[start + 1 : close]:
            content = _metadata_text(line)
            if not content or block_list.take(content):
                continue
            known, _ = _split_known_keys(content, dropped)
            if known:
                meta.update(known)
            elif not line.strip().startswith("#") and (match := _ANY_KEY_LINE.match(content)):
                meta[match.group(1)] = _unquote(match.group(2))
            block_list.after_key_line(content)
        block_list.flush()
        return meta, "\n".join(lines[close + 1 :]).strip()

    body_from = start + 1
    for idx in range(start + 1, len(lines)):
        if not lines[idx].strip():
            continue
        content = _metadata_text(lines[idx])
        if block_list.take(content):
            body_from = idx + 1
            continue
        known, body_at = _split_known_keys(content, dropped, unclosed=True)
        if not known:
            break
        meta.update(known)
        if body_at is not None:
            lines[idx] = _body_suffix(lines[idx], body_at)
            body_from = idx
            break
        block_list.after_key_line(content)
        body_from = idx + 1
    block_list.flush()
    if not meta:
        return {}, text.strip()
    return meta, "\n".join(lines[body_from:]).strip()


def extract_gdrive_file_id(correlation_key: str | None) -> str | None:
    if correlation_key and correlation_key.startswith(_GDRIVE_KEY_PREFIX):
        file_id = correlation_key.removeprefix(_GDRIVE_KEY_PREFIX).strip()
        return file_id or None
    return None


class ProxyResponseLike(Protocol):
    @property
    def status_code(self) -> int: ...
    @property
    def body(self) -> str: ...


class ServiceProxy(Protocol):
    def call_service(
        self,
        *,
        service_name: str,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> ProxyResponseLike: ...

    # The response body as bytes, with its headers: for the binary 'download' operation.
    def call_service_bytes(
        self,
        *,
        service_name: str,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> ProxyBytesResponseLike: ...


class ProxyBytesResponseLike(Protocol):
    @property
    def status_code(self) -> int: ...
    @property
    def body(self) -> bytes: ...
    @property
    def headers(self) -> Mapping[str, str]: ...


class DriveProxyError(RuntimeError):
    def __init__(self, op: str, status_code: int, reason: str) -> None:
        super().__init__(f"Drive queue proxy refused '{op}' (HTTP {status_code}): {reason}")
        self.op = op
        self.status_code = status_code
        self.reason = reason


def _meta_from_json(item: Any) -> DriveFileMeta:
    return DriveFileMeta(
        file_id=str(item["id"]),
        name=str(item.get("name", "")),
        mime_type=str(item.get("mimeType", "text/markdown")),
        modified_time=str(item.get("modifiedTime", "")),
        parents=tuple(str(p) for p in item.get("parents", ())),
        size=int(item["size"]) if str(item.get("size", "")).isdigit() else None,
    )


def _error_reason(body: bytes | str) -> str:
    try:
        data: object = json.loads(body) if body else {}
    except (json.JSONDecodeError, UnicodeDecodeError):
        data = {}
    if not isinstance(data, dict):
        return "no reason given"
    return str(cast(dict[str, Any], data).get("error") or "no reason given")


class ProxiedDriveClient:
    # Holds no Google credential: the external proxy owns the service account key, talks to Drive
    # and returns only queue business results (file metadata, text, ok).
    def __init__(self, proxy: ServiceProxy, *, service_name: str = "gdrive-queue") -> None:
        self._proxy = proxy
        self._service = service_name

    def _call(self, op: str, payload: dict[str, Any]) -> dict[str, Any]:
        resp = self._proxy.call_service(service_name=self._service, method="POST", path=op, payload=payload)
        try:
            raw: object = json.loads(resp.body) if resp.body else {}
        except json.JSONDecodeError:
            raw = {}
        data = cast(dict[str, Any], raw) if isinstance(raw, dict) else {}
        if resp.status_code != 200:
            raise DriveProxyError(op, resp.status_code, str(data.get("error") or "no reason given"))
        return data

    def find_subfolders(self, parent_id: str) -> dict[str, str]:
        folders = self._call("subfolders", {"parent_id": parent_id}).get("folders", {})
        return {str(k): str(v) for k, v in folders.items()}

    def list_files(self, folder_id: str) -> list[DriveFileMeta]:
        return [_meta_from_json(item) for item in self._call("list", {"folder_id": folder_id}).get("files", [])]

    def get_file_meta(self, file_id: str) -> DriveFileMeta:
        return _meta_from_json(self._call("meta", {"file_id": file_id})["file"])

    def read_text(self, file_meta: DriveFileMeta) -> str:
        # The proxy decides export vs. download from Drive's own metadata, not from the caller.
        return str(self._call("read", {"file_id": file_meta.file_id})["text"])

    def append_text(self, file_id: str, mime_type: str, addition: str) -> None:
        _ = mime_type
        self._call("append", {"file_id": file_id, "text": addition})

    def move_file(self, file_id: str, *, add_parent: str, remove_parent: str) -> None:
        self._call("move", {"file_id": file_id, "add_parent": add_parent, "remove_parent": remove_parent})

    def download(self, file_meta: DriveFileMeta) -> DriveDownload:
        return self._download("download", file_meta)

    def source_folder(self, *, name: str | None = None, folder_id: str | None = None) -> tuple[str, list[DriveFileMeta]]:
        data = self._call("source_folder", {"folder_id": folder_id} if folder_id else {"name": name or ""})
        folder = data.get("folder")
        name = cast(dict[str, Any], folder).get("name", "") if isinstance(folder, dict) else ""
        return str(name), [
            _meta_from_json(item) for item in data.get("files", [])]

    def download_source(self, file_meta: DriveFileMeta, *, folder_id: str | None = None) -> DriveDownload:
        return self._download("source_download", file_meta, folder_id=folder_id)

    def _download(self, op: str, file_meta: DriveFileMeta, *, folder_id: str | None = None) -> DriveDownload:
        # The body is the file itself; name and types come back in headers. The proxy enforces the folder and size.
        payload = {"file_id": file_meta.file_id}
        if folder_id is not None:
            payload["folder_id"] = folder_id
        resp = self._proxy.call_service_bytes(
            service_name=self._service, method="POST", path=op, payload=payload
        )
        if resp.status_code != 200:
            raise DriveProxyError(op, resp.status_code, _error_reason(resp.body))
        headers = {k.lower(): v for k, v in resp.headers.items()}
        return DriveDownload(
            name=urllib.parse.unquote(headers.get("x-drive-file-name", "")) or file_meta.name,
            mime_type=headers.get("x-drive-mime-type", "") or "application/octet-stream",
            content=resp.body,
            export_mime_type=headers.get("x-drive-export-mime-type", ""),
        )


class DriveTaskPoller:
    def __init__(
        self,
        handler: EventHandler,
        *,
        client: DriveClientProtocol,
        default_inbox_id: str = "default",
        root_folder_id: str | None = None,
        pending_folder_id: str | None = None,
        in_progress_folder_id: str | None = None,
        done_folder_id: str | None = None,
        failed_folder_id: str | None = None,
        sessions: SessionStorePort | None = None,
    ) -> None:
        self._handler = handler
        self._client = client
        self._default_inbox_id = default_inbox_id
        # None: a revision goes where its frontmatter says even while the file's task is open in another inbox.
        self._sessions = sessions
        self._root_folder_id = root_folder_id
        self._explicit_ids = (
            pending_folder_id,
            in_progress_folder_id,
            done_folder_id,
            failed_folder_id,
        )
        self._folders: DriveQueueFolders | None = None
        # external_id -> inbox_id of revisions seen in 待执行/ by the last poll.
        self._inbox_by_revision: dict[str, str] = {}
        # Revisions whose ingest was a dropped duplicate: re-ingesting them every poll would add a row each time.
        self._dropped_revisions: set[str] = set()

    def ensure_folders(self) -> DriveQueueFolders:
        if self._folders is None:
            self._folders = resolve_queue_folders(
                self._client,
                root_folder_id=self._root_folder_id,
                pending_folder_id=self._explicit_ids[0],
                in_progress_folder_id=self._explicit_ids[1],
                done_folder_id=self._explicit_ids[2],
                failed_folder_id=self._explicit_ids[3],
            )
        return self._folders

    @staticmethod
    def _is_supported_task_file(meta: DriveFileMeta) -> bool:
        if meta.mime_type == _GOOGLE_DOC_MIME:
            return True
        if meta.name.lower().endswith(".md"):
            return True
        return meta.mime_type.startswith("text/")

    def _is_open(self, inbox_id: str, external_id: str) -> bool:
        return self._handler.has_open_event(inbox_id=inbox_id, source=_SOURCE, external_id=external_id)

    def _open_task_inbox(self, file_id: str) -> str | None:
        # One file is one task (work key gdrive:<id>): where an earlier revision is still queued or its session is
        # still open, a new revision follows it there instead of starting a second session elsewhere.
        key = f"{_GDRIVE_KEY_PREFIX}{file_id}"
        if self._sessions is not None:
            for status in ("active", "suspended"):
                for session in self._sessions.list_sessions(status=status):
                    if session.correlation_key == key and session.parent_session_id is None:
                        return session.inbox_id
        for external_id, inbox_id in self._inbox_by_revision.items():
            if external_id.startswith(f"{key}:") and self._is_open(inbox_id, external_id):
                return inbox_id
        return None

    def poll_once(self) -> list[IngestResult]:
        # A file stays in 待执行/ until its Run starts (DriveResultWriter.on_run_started moves it), so every poll
        # sees queued files again: the Inbox state, not the folder, says whether one is already taken.
        folders = self.ensure_folders()
        files = self._client.list_files(folders.pending_id)
        results: list[IngestResult] = []
        listed: dict[str, str] = {}
        for meta in files:
            if not self._is_supported_task_file(meta):
                continue
            external_id = f"gdrive:{meta.file_id}:{meta.modified_time}"
            known_inbox = self._inbox_by_revision.get(external_id)
            if known_inbox is not None:
                # Same revision as an earlier poll: skip the read while it is queued or after it was dropped.
                listed[external_id] = known_inbox
                if external_id in self._dropped_revisions or self._is_open(known_inbox, external_id):
                    continue
            raw_text = self._client.read_text(meta)
            dropped: list[str] = []
            frontmatter, body = parse_task_markdown(raw_text, dropped)
            if dropped:
                logging.getLogger(__name__).warning(
                    "Drive task %s (%s): dropped unknown frontmatter key(s) %s from a joined line",
                    meta.file_id, meta.name, ", ".join(dropped),
                )
            if problem := base_ref_problem(frontmatter.get(BASE_REF_KEY, "")):
                self._refuse(meta, problem)
                continue
            inbox_id = frontmatter.get("scope") or self._default_inbox_id
            open_inbox = self._open_task_inbox(meta.file_id)
            if open_inbox is not None and open_inbox != inbox_id:
                logging.getLogger(__name__).warning(
                    "Drive task %s (%s): revision %s goes to %s, where the file's task is open, not to %s",
                    meta.file_id, meta.name, meta.modified_time, open_inbox, inbox_id,
                )
                inbox_id = open_inbox
            listed[external_id] = inbox_id
            if self._is_open(inbox_id, external_id):
                continue
            correlation_key = f"gdrive:{meta.file_id}"
            payload: dict[str, Any] = {
                "title": frontmatter.get("title") or meta.name,
                "body": body,
                "priority": frontmatter.get("priority", ""),
                "drive_file_id": meta.file_id,
                "drive_file_name": meta.name,
                "drive_mime_type": meta.mime_type,
                "drive_modified_time": meta.modified_time,
            }
            # executor_id is the old name of agent_id.
            for key in ("agent_id", "executor_id"):
                if frontmatter.get(key):
                    payload[key] = frontmatter[key]
            # Guidance selection for role executors, as comma-separated lists.
            # attachments: Drive file IDs or names in 附件/, fetched when the Run starts; also `[a, b]`.
            for key in ("activities", "tags", BASE_REF_KEY, "attachments"):
                if frontmatter.get(key):
                    payload[key] = frontmatter[key]
            # As written, empty or unusable too: the Run refuses it, and the task's file says why.
            if ATTEMPT_NOTES_KEY in frontmatter:
                payload[ATTEMPT_NOTES_KEY] = frontmatter[ATTEMPT_NOTES_KEY]

            ingest_res = self._handler.ingest(
                inbox_id=inbox_id,
                source=_SOURCE,
                external_id=external_id,
                correlation_key=correlation_key,
                payload=payload,
            )
            # Hibernaut may queue it elsewhere: at the project's main inbox, or with the open task its key names.
            listed[external_id] = ingest_res.inbox_id or inbox_id
            if ingest_res.duplicate:
                self._dropped_revisions.add(external_id)
                logging.getLogger(__name__).warning(
                    "Drive task %s (%s) in 待执行 was already processed at revision %s; edit it to run it again",
                    meta.file_id,
                    meta.name,
                    meta.modified_time,
                )
            results.append(ingest_res)
        # Forget revisions no longer queued, so the memory stays bounded by the 待执行/ listing.
        self._inbox_by_revision = listed
        self._dropped_revisions &= listed.keys()
        return results

    def _refuse(self, meta: DriveFileMeta, problem: str) -> None:
        # Moved before the reason is appended: the append changes modifiedTime, and a new revision still in 待执行/
        # would be read and refused again on every poll. A failed move leaves the file as it is for the next poll.
        log = logging.getLogger(__name__)
        try:
            self._client.move_file(meta.file_id, add_parent=self.ensure_folders().failed_id,
                                   remove_parent=self.ensure_folders().pending_id)
        except Exception as exc:  # noqa: BLE001
            log.warning("Drive task %s (%s) refused (%s) but did not move to 失败/: %s", meta.file_id, meta.name,
                        problem, exc)
            return
        log.warning("Drive task %s (%s) refused: %s", meta.file_id, meta.name, problem)
        block = (
            "## 执行结果（Hibernaut）\n"
            f"- 时间：{utc_now_iso()}\n"
            "- 状态：未受理（frontmatter 无效，没有派给执行器）\n\n"
            f"错误摘要：{problem}\n改好后把文件移回 待执行/ 重新派发。"
        )
        try:
            self._client.append_text(meta.file_id, meta.mime_type, block)
        except Exception as exc:  # noqa: BLE001
            log.warning("Drive task %s (%s) moved to 失败/ without its reason: %s", meta.file_id, meta.name, exc)

    async def run_forever(
        self,
        *,
        interval_seconds: float = 30.0,
        stop_event: asyncio.Event,
    ) -> None:
        while not stop_event.is_set():
            try:
                await asyncio.to_thread(self.poll_once)
            except Exception:  # noqa: BLE001
                logging.getLogger(__name__).exception("Google Drive task poll failed")
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
            except TimeoutError:
                continue


class DriveResultWriter:
    def __init__(
        self,
        *,
        client: DriveClientProtocol,
        sessions: SessionStorePort,
        inner_channel: ChannelPort | None = None,
        root_folder_id: str | None = None,
        pending_folder_id: str | None = None,
        in_progress_folder_id: str | None = None,
        done_folder_id: str | None = None,
        failed_folder_id: str | None = None,
        attachments_folder_id: str | None = None,
        attachments: DriveAttachmentStore | None = None,
    ) -> None:
        self._client = client
        self._sessions = sessions
        self._inner = inner_channel
        self._root_folder_id = root_folder_id
        self._explicit_ids = (
            pending_folder_id,
            in_progress_folder_id,
            done_folder_id,
            failed_folder_id,
        )
        self._attachments_folder_id = attachments_folder_id
        self._attachments = attachments
        self._folders: DriveQueueFolders | None = None
        self._reported_keys: set[str] = set()

    def ensure_folders(self) -> DriveQueueFolders:
        if self._folders is None:
            self._folders = resolve_queue_folders(
                self._client,
                root_folder_id=self._root_folder_id,
                pending_folder_id=self._explicit_ids[0],
                in_progress_folder_id=self._explicit_ids[1],
                done_folder_id=self._explicit_ids[2],
                failed_folder_id=self._explicit_ids[3],
                attachments_folder_id=self._attachments_folder_id,
            )
        return self._folders

    def _move_if_in_progress(self, file_id: str, meta: DriveFileMeta, target_folder_id: str) -> None:
        folders = self.ensure_folders()
        remove_parent = (
            folders.in_progress_id
            if (not meta.parents or folders.in_progress_id in meta.parents)
            else meta.parents[0]
        )
        if remove_parent != target_folder_id:
            self._client.move_file(
                file_id,
                add_parent=target_folder_id,
                remove_parent=remove_parent,
            )

    def _move_out_of_pending(self, file_id: str, meta: DriveFileMeta, target_folder_id: str) -> None:
        folders = self.ensure_folders()
        if folders.pending_id in meta.parents:
            self._client.move_file(file_id, add_parent=target_folder_id, remove_parent=folders.pending_id)

    def on_run_started(
        self,
        inbox_id: str,
        events: Sequence[Event],
        correlation_key: str | None,
    ) -> dict[str, dict[str, Any]] | None:
        # RunStartListener: a queued file moves to 执行中/ only once a Worker starts its Run. A file someone already
        # moved elsewhere (or a resumed task already in 执行中/) is left where it is. A failed move is logged and
        # the attachments are still fetched: neither stops the Run.
        _ = inbox_id
        file_ids = {
            fid
            for key in (correlation_key, *(evt.correlation_key for evt in events))
            if (fid := extract_gdrive_file_id(key))
        }
        for file_id in sorted(file_ids):
            try:
                folders = self.ensure_folders()
                self._move_out_of_pending(file_id, self._client.get_file_meta(file_id), folders.in_progress_id)
            except Exception as exc:  # noqa: BLE001
                logging.getLogger(__name__).warning("Drive task %s did not move to 执行中/: %s", file_id, exc)
        return self._with_attachments(events)

    def _with_attachments(self, events: Sequence[Event]) -> dict[str, dict[str, Any]] | None:
        # The newest revision of each task file in the batch gets the 附件 section appended to its body. Only this
        # Run's copy of the payload changes, so a restarted Run fetches the files again.
        newest: dict[str, Event] = {}
        for evt in events:
            file_id = evt.payload.get("drive_file_id")
            if isinstance(file_id, str) and extract_gdrive_file_id(evt.correlation_key) == file_id:
                newest[file_id] = evt
        amended: dict[str, dict[str, Any]] = {}
        for file_id, evt in newest.items():
            section = self._attachment_section(file_id, evt.payload)
            if section:
                body = str(evt.payload.get("body") or "").rstrip()
                amended[evt.event_id] = {**evt.payload, "body": f"{body}\n\n{section}" if body else section}
        return amended or None

    def _attachment_section(self, file_id: str, payload: Mapping[str, Any]) -> str:
        refs = split_attachment_refs(payload.get("attachments"))
        if self._attachments is None:
            # Unreachable from configuration, which always sets an attachments directory.
            return render_attachment_section(
                [FetchedAttachment(ref=r, error="Hibernaut 没有配置附件目录（gdrive.attachments_dir）") for r in refs]
            )
        try:
            folder_id = self.ensure_folders().attachments_id
        except Exception as exc:  # noqa: BLE001
            return render_attachment_section(
                [FetchedAttachment(ref=r, error=f"无法确定 {ATTACHMENTS_FOLDER_NAME}/ 目录：{exc}") for r in refs]
            )
        body = str(payload.get("body") or "")
        return render_attachment_section(self._attachments.fetch(file_id, folder_id=folder_id, refs=refs, body=body))

    def sweep_attachments(self) -> list[str]:
        # Drops the attachment directories of tasks with no active or suspended session. Directories are listed
        # before sessions: a Run saves its active session before it downloads, so a directory seen here whose session
        # is open is never mistaken for an orphan.
        if self._attachments is None:
            return []
        try:
            held = self._attachments.task_ids()
            if not held:
                return []
            open_ids = {
                fid
                for status in ("active", "suspended")
                for session in self._sessions.list_sessions(status=status)
                if (fid := extract_gdrive_file_id(session.correlation_key))
            }
            removed = [fid for fid in held if fid not in open_ids and self._attachments.remove(fid)]
        except OSError:
            logging.getLogger(__name__).warning("Sweeping Drive task attachments failed", exc_info=True)
            return []
        if removed:
            logging.getLogger(__name__).info("Removed attachments of closed Drive tasks: %s", ", ".join(removed))
        return removed

    def _drop_attachments(self, file_id: str) -> None:
        if self._attachments is not None:
            self._attachments.remove(file_id)

    def write_emit(
        self,
        file_id: str,
        *,
        messages: Sequence[str],
        executor_id: str | None = None,
        session_id: str | None = None,
        dedup_key: str | None = None,
    ) -> bool:
        if dedup_key and dedup_key in self._reported_keys:
            return False
        folders = self.ensure_folders()
        meta = self._client.get_file_meta(file_id)
        body = "\n\n".join(msg.strip() for msg in messages if msg.strip()) or "(no output)"
        block = (
            "## 执行结果（Hibernaut）\n"
            f"- 时间：{utc_now_iso()}\n"
            "- 状态：已完成（Emit）\n"
            f"- 执行器：{executor_id or 'unknown'}\n"
            f"- 会话：{session_id or 'unknown'}\n\n"
            f"{body}"
        )
        self._client.append_text(file_id, meta.mime_type, block)
        self._move_if_in_progress(file_id, meta, folders.done_id)
        if dedup_key:
            self._reported_keys.add(dedup_key)
        return True

    def write_suspend(
        self,
        file_id: str,
        *,
        prompt: str,
        request_id: str,
        executor_id: str | None = None,
        session_id: str | None = None,
        dedup_key: str | None = None,
    ) -> bool:
        if dedup_key and dedup_key in self._reported_keys:
            return False
        meta = self._client.get_file_meta(file_id)
        # The start move may have failed. Park the file in 执行中/ before appending: the append changes its
        # modifiedTime, and a poll seeing that new revision in 待执行/ would queue the suspended task again.
        self._move_out_of_pending(file_id, meta, self.ensure_folders().in_progress_id)
        block = (
            "## 执行结果（Hibernaut）\n"
            f"- 时间：{utc_now_iso()}\n"
            "- 状态：等待审批（Suspend，文件保留在执行中）\n"
            f"- 执行器：{executor_id or 'unknown'}\n"
            f"- 会话：{session_id or 'unknown'}\n"
            f"- 审批请求 ID：{request_id}\n\n"
            f"{prompt.strip()}"
        )
        self._client.append_text(file_id, meta.mime_type, block)
        if dedup_key:
            self._reported_keys.add(dedup_key)
        return True

    def write_failure(
        self,
        file_id: str,
        *,
        error: str,
        event_id: str | None = None,
        attempts: int = 0,
        session_id: str | None = None,
        dedup_key: str | None = None,
    ) -> bool:
        if dedup_key and dedup_key in self._reported_keys:
            return False
        folders = self.ensure_folders()
        meta = self._client.get_file_meta(file_id)
        block = (
            "## 执行结果（Hibernaut）\n"
            f"- 时间：{utc_now_iso()}\n"
            "- 状态：失败（failed）\n"
            f"- 事件 ID：{event_id or 'unknown'}\n"
            f"- 会话：{session_id or 'unknown'}\n"
            f"- 尝试次数：{attempts}\n\n"
            f"错误摘要：{error.strip() or 'unknown error'}"
        )
        self._client.append_text(file_id, meta.mime_type, block)
        self._move_if_in_progress(file_id, meta, folders.failed_id)
        if dedup_key:
            self._reported_keys.add(dedup_key)
        # 失败/ ends the task in the queue; a rerun moved back to 待执行/ fetches its attachments again.
        self._drop_attachments(file_id)
        return True

    def handle_run_report(self, report: RunReport) -> bool:
        try:
            return self._write_report(report)
        finally:
            # After every Run: a session that closed (this one, or one closed through MCP) no longer needs its files.
            self.sweep_attachments()

    def _write_report(self, report: RunReport) -> bool:
        if report.rejected is not None:
            if report.pending_elsewhere:
                return False
            file_id = extract_gdrive_file_id(report.correlation_key)
            if file_id is None:
                return False
            return self.write_failure(file_id, error=report.rejected, event_id=report.event_ids[0],
                                      session_id=report.session_id, dedup_key=f"failed:{report.event_ids[0]}")
        if not report.session_id:
            return False
        session = self._sessions.get(report.session_id)
        if session is None:
            return False
        # A finished task's session is closed after its Run, which clears its correlation_key.
        file_id = extract_gdrive_file_id(report.correlation_key or session.correlation_key)
        if not file_id:
            return False
        dedup = f"report:{report.session_id}:{','.join(report.event_ids)}"
        if isinstance(report.outcome, Emit):
            if report.pending_elsewhere:
                # Another agent goes on with the task; the Run that finishes it writes the result.
                return False
            return self.write_emit(
                file_id,
                messages=report.outcome.messages,
                executor_id=session.executor_id,
                session_id=session.session_id,
                dedup_key=dedup,
            )
        if isinstance(report.outcome, Suspend) and report.outcome.resume_after_seconds is None and not report.consulting_dispatcher:
            return self.write_suspend(
                file_id,
                prompt=report.outcome.prompt,
                request_id=report.outcome.request_id,
                executor_id=session.executor_id,
                session_id=session.session_id,
                dedup_key=f"suspend:{report.outcome.request_id}",
            )
        return False

    def handle_failed_event(
        self,
        event: Event,
        *,
        error: str | None = None,
        attempts: int = 0,
    ) -> bool:
        if event.source == FORWARD_SOURCE and event.payload.get("return_to"):
            # The failure went back to the agent that forwarded the work; the task goes on there.
            return False
        session = self._sessions.get(event.session_id) if event.session_id else None
        if session is not None and session.forward is not None and event.event_id in session.forward.owed_failures:
            return False
        origin = event.payload.get("origin_key")
        file_id = extract_gdrive_file_id(origin if isinstance(origin, str) else event.correlation_key)
        if not file_id:
            return False
        return self.write_failure(
            file_id,
            error=error or "executor failed",
            event_id=event.event_id,
            attempts=attempts,
            session_id=event.session_id,
            dedup_key=f"failed:{event.event_id}",
        )

    async def send(
        self,
        inbox_id: str,
        content: str,
        metadata: dict[str, Any],
    ) -> None:
        if self._inner is not None:
            await self._inner.send(inbox_id, content, metadata)

        corr_key = metadata.get("correlation_key")
        session_id = metadata.get("session_id")
        session = self._sessions.get(str(session_id)) if isinstance(session_id, str) and session_id else None
        if not isinstance(corr_key, str) and session is not None:
            corr_key = session.correlation_key
        file_id = extract_gdrive_file_id(corr_key if isinstance(corr_key, str) else None)
        if not file_id:
            return

        kind = str(metadata.get("kind", ""))
        if kind == "approval_request":
            req_id = str(metadata.get("request_id") or "")
            await asyncio.to_thread(
                self.write_suspend,
                file_id,
                prompt=content,
                request_id=req_id,
                executor_id=session.executor_id if session else None,
                session_id=session.session_id if session else None,
                dedup_key=f"suspend:{req_id}" if req_id else None,
            )
        elif kind == "emit" and "run_id" not in metadata:
            # A worker Emit carries run_id and is already written by handle_run_report.
            await asyncio.to_thread(
                self.write_emit,
                file_id,
                messages=(content,),
                executor_id=session.executor_id if session else None,
                session_id=session.session_id if session else None,
                dedup_key=f"channel-emit:{file_id}:{hash(content)}",
            )
