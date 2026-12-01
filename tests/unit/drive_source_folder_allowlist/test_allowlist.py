import pytest

from agent_runtime.adapters.credential_proxy.gdrive_queue import DriveQueueGuard, ProxyRefused, load_proxy_config
from agent_runtime.adapters.gdrive_contract import QUEUE_FOLDER_NAMES
from tests.support.new_project import MemoryDrive

DEV = "dev-folder"


def _drive() -> MemoryDrive:
    drive = MemoryDrive()
    for i, name in enumerate(QUEUE_FOLDER_NAMES):
        drive.folder(f"q{i}", name, parent="queue")
    drive.folder(DEV, "dev", parent="someone-elses-drive")
    drive.file("pkg", "auradesk_v0.9.47_src.tar.gz", b"tar", DEV, "2026-12-01")
    drive.folder("other", "other", parent="someone-elses-drive")
    drive.file("secret", "secret.txt", b"no", "other", "2026-12-01")
    return drive


def test_listed_folder_is_readable_without_a_sources_root():
    drive = _drive()
    guard = DriveQueueGuard(drive, root_folder_id="queue", source_folder_ids=(DEV,))

    listed = guard.source_folder({"folder_id": DEV})
    got = guard.download_source({"folder_id": DEV, "file_id": "pkg"})

    assert listed["folder"] == {"id": DEV, "name": "dev"}
    assert [f["name"] for f in listed["files"]] == ["auradesk_v0.9.47_src.tar.gz"]
    assert got.content == b"tar"


def test_folder_outside_the_list_stays_refused():
    drive = _drive()
    guard = DriveQueueGuard(drive, root_folder_id="queue", source_folder_ids=(DEV,))

    with pytest.raises(ProxyRefused) as listing:
        guard.source_folder({"folder_id": "other"})
    with pytest.raises(ProxyRefused) as download:
        guard.download_source({"folder_id": "other", "file_id": "secret"})
    with pytest.raises(ProxyRefused) as smuggled:
        guard.download_source({"folder_id": DEV, "file_id": "secret"})

    assert (listing.value.status, download.value.status, smuggled.value.status) == (403, 403, 403)
    assert drive.downloads == []


def test_listed_queue_folder_is_still_refused():
    drive = MemoryDrive()
    for i, name in enumerate(QUEUE_FOLDER_NAMES):
        drive.folder(f"q{i}", name, parent="queue")
    guard = DriveQueueGuard(drive, root_folder_id="queue", source_folder_ids=("q0",))

    with pytest.raises(ProxyRefused) as exc:
        guard.source_folder({"folder_id": "q0"})
    assert exc.value.status == 403


def test_config_reads_the_list_and_rejects_bad_ids(tmp_path):
    key = tmp_path / "sa.json"
    key.write_text("{}")
    token = tmp_path / "client.token"
    token.write_text("x" * 32)
    key.chmod(0o600)
    token.chmod(0o600)
    base = f'root_folder_id = "queue"\nservice_account_key_file = "{key}"\nclient_token_file = "{token}"\n'
    cfg = tmp_path / "config.toml"

    cfg.write_text(base + f'source_folder_ids = ["{DEV}"]\n')
    assert load_proxy_config(cfg).source_folder_ids == (DEV,)

    cfg.write_text(base + 'source_folder_ids = ["../x"]\n')
    with pytest.raises(ValueError, match="source_folder_ids"):
        load_proxy_config(cfg)
    cfg.write_text(base + f'source_folder_ids = "{DEV}"\n')
    with pytest.raises(ValueError, match="source_folder_ids"):
        load_proxy_config(cfg)
