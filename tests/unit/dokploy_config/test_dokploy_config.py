"""[ops_tools] dokploy_proxy_url and dokploy_proxy_token_file: the Linux path to Dokploy, both or neither."""
from pathlib import Path

import pytest

from agent_runtime.app.config import OpsToolsConfig, RuntimeConfig, parse_ops_tools


def parse(raw: dict[str, object], base: Path) -> OpsToolsConfig:
    return parse_ops_tools(raw, RuntimeConfig(), base)


def test_the_proxy_is_optional_and_off_by_default(tmp_path: Path) -> None:
    config = parse({"dokploy_script": "x.sh"}, tmp_path)
    assert (config.dokploy_proxy_url, config.dokploy_proxy_token_file) == ("", "")


def test_both_settings_together(tmp_path: Path) -> None:
    config = parse({"dokploy_script": "x.sh", "dokploy_proxy_url": "http://127.0.0.1:9200",
                    "dokploy_proxy_token_file": "proxy.token"}, tmp_path)
    assert config.dokploy_proxy_url == "http://127.0.0.1:9200"
    assert config.dokploy_proxy_token_file == str(tmp_path / "proxy.token")


@pytest.mark.parametrize("raw, message", [
    ({"dokploy_proxy_url": "http://127.0.0.1:9200"}, "dokploy_proxy_token_file"),
    ({"dokploy_proxy_token_file": "t"}, "dokploy_proxy_url"),
    ({"dokploy_proxy_url": "https://flashflock.com", "dokploy_proxy_token_file": "t"}, "loopback"),
    ({"dokploy_proxy_url": "http://127.0.0.1:9200/api", "dokploy_proxy_token_file": "t"}, "loopback"),
])
def test_half_a_proxy_or_one_elsewhere_is_refused(tmp_path: Path, raw: dict[str, object], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        parse({"dokploy_script": "x.sh", **raw}, tmp_path)
