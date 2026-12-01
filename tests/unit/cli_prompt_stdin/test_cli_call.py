import pytest

from agent_runtime.adapters.executor_cli.executor import (
    DEFAULT_CLI_TEMPLATES,
    MAX_ARG_BYTES,
    PromptTooLong,
    render_cli_call,
)
from agent_runtime.app.config import parse_config

# Linux refuses any single argv string of 128 KiB or more (MAX_ARG_STRLEN), whatever the total.
BIG = "x" * (200 * 1024)


def test_a_prompt_over_128k_goes_on_stdin_and_no_argument_reaches_the_limit() -> None:
    call = render_cli_call(("-p", "{prompt}", "--json-schema", "{review_schema}"), prompt=BIG, review_schema="{}")

    assert call.argv == ["-p", "--json-schema", "{}"]
    assert call.stdin == BIG
    assert all(len(arg.encode()) < MAX_ARG_BYTES for arg in call.argv)


def test_without_a_placeholder_the_prompt_goes_on_stdin_instead_of_the_last_argument() -> None:
    call = render_cli_call(("-p",), prompt="task")

    assert (call.argv, call.stdin) == (["-p"], "task")


def test_the_other_placeholders_are_still_filled() -> None:
    call = render_cli_call(("-p", "{prompt}", "--resume", "{executor_session_id}"), prompt="hi {executor_session_id}",
                           executor_session_id="s1")

    assert (call.argv, call.stdin) == (["-p", "--resume", "s1"], "hi {executor_session_id}")


def test_a_prompt_inside_a_longer_argument_stays_there() -> None:
    call = render_cli_call(("--prompt={prompt}",), prompt="task")

    assert (call.argv, call.stdin) == (["--prompt=task"], None)


def test_argv_mode_keeps_the_old_placement() -> None:
    assert render_cli_call(("-c",), prompt="task", prompt_via="argv").argv == ["-c", "task"]
    assert render_cli_call(("-c", "{prompt}", "-v"), prompt="task", prompt_via="argv").argv == ["-c", "task", "-v"]


@pytest.mark.parametrize("args, via", [(("-c",), "argv"), (("--prompt={prompt}",), "stdin")])
def test_a_prompt_that_must_stay_in_argv_and_is_too_long_fails_before_exec(args: tuple[str, ...], via: str) -> None:
    with pytest.raises(PromptTooLong, match="128 KiB"):
        render_cli_call(args, prompt=BIG, prompt_via=via)  # pyright: ignore[reportArgumentType]


def test_only_dsh_keeps_the_prompt_in_argv_by_default() -> None:
    vias = {name: t.prompt_via for name, t in DEFAULT_CLI_TEMPLATES.items()}

    assert vias == {"claude": "stdin", "cursor-agent": "stdin", "grok": "stdin", "dsh": "argv"}


def test_prompt_via_is_read_from_the_config_and_checked() -> None:
    config = parse_config({"executors": {"x": {"command": "x", "prompt_via": "argv"}}})
    assert config.executors["x"].prompt_via == "argv"
    assert parse_config({"executors": {"y": {"command": "y"}}}).executors["y"].prompt_via == "stdin"

    with pytest.raises(ValueError, match="prompt_via"):
        parse_config({"executors": {"z": {"command": "z", "prompt_via": "file"}}})
