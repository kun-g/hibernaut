import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass, field

import pytest

from agent_runtime.adapters.credential_proxy.gdrive_queue import DriveQueueGuard, ProxyRefused, RequestFolder
from agent_runtime.adapters.gdrive_contract import DriveFileMeta
from tests.support.new_project import FOLDER, MemoryDrive

REQUESTS = "requests-folder"


@dataclass
class UploadDrive(MemoryDrive):
    # MemoryDrive plus the writes a request upload makes; `fail_on` names a file whose upload raises.
    fail_on: str = ""
    trashed: list[str] = field(default_factory=list[str])
    texts: dict[str, tuple[str, str]] = field(default_factory=dict[str, tuple[str, str]])
    _next: int = 0

    def _id(self) -> str:
        self._next += 1
        return f"new-{self._next}"

    properties: dict[str, dict[str, str]] = field(default_factory=dict[str, dict[str, str]])

    def create_folder(self, name: str, parent_id: str, properties: Mapping[str, str]) -> str:
        folder_id = self._id()
        self.folder(folder_id, name, parent=parent_id)
        self.properties[folder_id] = dict(properties)
        return folder_id

    def set_properties(self, file_id: str, properties: Mapping[str, str]) -> None:
        self.properties.setdefault(file_id, {}).update(properties)

    def upload_text(self, name: str, parent_id: str, text: str, mime_type: str) -> str:
        if name == self.fail_on:
            raise OSError("upload interrupted")
        file_id = self._id()
        self.file(file_id, name, text.encode(), parent_id, "2026-12-01", mime_type)
        self.texts[file_id] = (text, mime_type)
        return file_id

    def trash(self, file_id: str) -> None:
        self.trashed.append(file_id)
        del self.entries[file_id]

    def folders_named(self, parent_id: str, name: str) -> list[str]:
        return [i for i, e in self.entries.items()
                if e.meta.mime_type == FOLDER and e.meta.name == name and parent_id in e.meta.parents]

    def request_folders(self, parent_id: str, name: str) -> list[RequestFolder]:
        props = self.properties
        return [RequestFolder(i, props.get(i, {}).get("hbRequestDigest", ""),
                              props.get(i, {}).get("hbRequestComplete") == "1")
                for i in self.folders_named(parent_id, name)]

    def folder_meta(self, folder_id: str) -> tuple[DriveFileMeta, bool]:
        return self.get_file_meta(folder_id), True


def _setup(**guard_kwargs: object) -> tuple[UploadDrive, DriveQueueGuard]:
    drive = UploadDrive()
    drive.folder(REQUESTS, "requests", parent="dev")
    drive.folder("dev", "dev", parent="aura")
    drive.folder("old", "2026-11-30-old", parent=REQUESTS)
    kwargs: dict[str, object] = {"requests_folder_id": REQUESTS, **guard_kwargs}
    return drive, DriveQueueGuard(drive, root_folder_id="queue", requests_drive=drive, **kwargs)  # pyright: ignore[reportArgumentType]


def _files(*names: str) -> list[dict[str, str]]:
    return [{"name": n, "text": f"content of {n}\n"} for n in names]


def test_creates_a_request_folder_with_its_files_inside_requests():
    drive, guard = _setup()

    got = guard.handle("request_create", {"name": "2026-12-01-admin-users", "files": _files("README.md", "0005-fix.patch")})

    folder_id = got["folder"]["id"]
    assert drive.get_file_meta(folder_id).parents == (REQUESTS,)
    assert drive.get_file_meta(folder_id).name == "2026-12-01-admin-users"
    assert [f["name"] for f in got["files"]] == ["README.md", "0005-fix.patch"]
    assert [drive.get_file_meta(f["id"]).parents for f in got["files"]] == [(folder_id,), (folder_id,)]
    readme, patch = (drive.texts[f["id"]] for f in got["files"])
    assert readme == ("content of README.md\n", "text/markdown")
    assert patch == ("content of 0005-fix.patch\n", "text/plain")


def test_refuses_when_no_requests_folder_is_configured():
    drive = UploadDrive()
    guard = DriveQueueGuard(drive, root_folder_id="queue")

    with pytest.raises(ProxyRefused) as exc:
        guard.handle("request_create", {"name": "2026-12-01-x", "files": _files("README.md")})
    assert exc.value.status == 403
    assert "not configured" in exc.value.reason


@pytest.mark.parametrize(
    "body",
    [
        {"name": "../2026-12-01-x", "files": _files("README.md")},
        {"name": "admin-users", "files": _files("README.md")},
        {"name": "2026-12-01-Admin Users", "files": _files("README.md")},
        {"name": "2026-12-01-x", "files": []},
        {"name": "2026-12-01-x", "files": _files("fix.patch")},
        {"name": "2026-12-01-x", "files": _files("README.md", "../escape.patch")},
        {"name": "2026-12-01-x", "files": _files("README.md", ".hidden.md")},
        {"name": "2026-12-01-x", "files": _files("README.md", "run.sh")},
        {"name": "2026-12-01-x", "files": _files("README.md", "README.md")},
        {"name": "2026-12-01-x", "files": [{"name": "README.md", "text": ""}]},
        {"name": "2026-12-01-x", "files": [{"name": "README.md", "text": 3}]},
        {"name": "2026-12-01-x", "files": "README.md"},
        {"name": "2026-12-01-x", "files": _files("README.md"), "parent_id": "dev"},
    ],
)
def test_rejects_bad_names_and_files_without_writing(body):
    drive, guard = _setup()
    before = dict(drive.entries)

    with pytest.raises(ProxyRefused) as exc:
        guard.handle("request_create", body)
    assert exc.value.status == 400
    assert drive.entries == before


def test_refuses_a_name_already_in_requests():
    drive, guard = _setup()
    before = dict(drive.entries)

    with pytest.raises(ProxyRefused) as exc:
        guard.handle("request_create", {"name": "2026-11-30-old", "files": _files("README.md")})
    assert exc.value.status == 409
    assert drive.entries == before


def test_a_failed_upload_trashes_the_half_written_folder():
    drive, guard = _setup()
    drive.fail_on = "0005-fix.patch"

    with pytest.raises(OSError):
        guard.handle("request_create", {"name": "2026-12-01-x", "files": _files("README.md", "0005-fix.patch")})
    assert drive.trashed == ["new-1"]
    assert drive.folders_named(REQUESTS, "2026-12-01-x") == []


def test_check_reports_whether_the_requests_credential_can_add_files():
    drive, guard = _setup()
    drive.folder("dir-pending", "待执行", parent="queue")
    drive.folder("dir-progress", "执行中", parent="queue")
    drive.folder("dir-done", "已完成", parent="queue")
    drive.folder("dir-failed", "失败", parent="queue")

    assert f"requests = {REQUESTS} (requests, can add files)" in guard.check()


def test_check_fails_when_the_requests_credential_cannot_add_files():
    drive, guard = _setup()
    for i, name in enumerate(("待执行", "执行中", "已完成", "失败")):
        drive.folder(f"q{i}", name, parent="queue")
    drive.folder_meta = lambda folder_id: (drive.get_file_meta(folder_id), False)  # type: ignore[method-assign]

    with pytest.raises(ValueError, match="cannot add files to the requests folder"):
        guard.check()


class SlowDrive(UploadDrive):
    # Holds every folder creation long enough for a second request to arrive in between.
    def create_folder(self, name: str, parent_id: str, properties: Mapping[str, str]) -> str:
        time.sleep(0.05)
        return super().create_folder(name, parent_id, properties)


def test_concurrent_requests_with_one_name_create_one_folder():
    drive = SlowDrive()
    drive.folder(REQUESTS, "requests", parent="dev")
    guard = DriveQueueGuard(drive, root_folder_id="queue", requests_folder_id=REQUESTS, requests_drive=drive)
    outcomes: list[object] = []

    def send(n: int) -> None:
        body = {"name": "2026-12-01-x", "files": [{"name": "README.md", "text": f"version {n}\n"}]}
        try:
            outcomes.append(guard.handle("request_create", body))
        except ProxyRefused as exc:
            outcomes.append(exc.status)

    threads = [threading.Thread(target=send, args=(n,)) for n in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(drive.folders_named(REQUESTS, "2026-12-01-x")) == 1
    assert sorted(o for o in outcomes if isinstance(o, int)) == [409, 409, 409]


@pytest.mark.parametrize(("other", "ours_kept"), [("aaa-earlier", False), ("zzz-later", True)])
def test_a_race_with_another_proxy_leaves_exactly_one_folder(other, ours_kept):
    drive, guard = _setup()
    real_create = drive.create_folder

    def create_while_another_proxy_does(name: str, parent_id: str, properties: Mapping[str, str]) -> str:
        drive.folder(other, name, parent=parent_id)  # the other proxy got past the same check
        return real_create(name, parent_id, properties)

    drive.create_folder = create_while_another_proxy_does  # type: ignore[method-assign]
    body = {"name": "2026-12-01-x", "files": _files("README.md")}
    if ours_kept:
        assert guard.handle("request_create", body)["folder"]["id"] == "new-1"
        assert drive.trashed == []
    else:
        with pytest.raises(ProxyRefused) as exc:
            guard.handle("request_create", body)
        assert exc.value.status == 409
        assert drive.trashed == ["new-1"]
        assert drive.folders_named(REQUESTS, "2026-12-01-x") == [other]


def test_the_same_request_again_is_answered_as_delivered_without_writing():
    drive, guard = _setup()
    body = {"name": "2026-12-01-x", "files": _files("README.md", "0005-fix.patch")}
    first = guard.handle("request_create", body)
    entries = dict(drive.entries)

    again = guard.handle("request_create", body)

    assert drive.entries == entries
    assert again["existing"] is True
    assert again["folder"] == first["folder"]
    assert sorted(f["name"] for f in again["files"]) == ["0005-fix.patch", "README.md"]
    assert "existing" not in first


def test_same_name_with_other_content_or_unfinished_is_refused():
    drive, guard = _setup()
    guard.handle("request_create", {"name": "2026-12-01-x", "files": _files("README.md")})
    with pytest.raises(ProxyRefused, match="different folder") as exc:
        guard.handle("request_create", {"name": "2026-12-01-x", "files": _files("README.md", "0005-fix.patch")})
    assert exc.value.status == 409

    body = {"name": "2026-12-01-y", "files": _files("README.md")}
    guard.handle("request_create", body)
    folder = drive.folders_named(REQUESTS, "2026-12-01-y")[0]
    del drive.properties[folder]["hbRequestComplete"]  # as if another proxy were still writing it
    with pytest.raises(ProxyRefused, match="still being written") as exc:
        guard.handle("request_create", body)
    assert exc.value.status == 409
