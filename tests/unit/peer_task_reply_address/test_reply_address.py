"""The task message names where the result goes both ways: the receiver's name and its uds: address, for when
sending by name fails (a receiver running old code did not answer to its name for hours on 12-01). It also says the
"not yet read by its Claude" delivery note is normal: the receiver is not a Claude session and never reads it."""
import json

from agent_runtime.adapters.executor_cli.peer_handoff import TASK_HEADER, resend_message, task_message

ADDR = "uds:/tmp/cc-socks/879.sock"


def header(body: str) -> dict:
    first = body.split("\n", 1)[0]
    assert first.startswith(TASK_HEADER + " ")
    return json.loads(first[len(TASK_HEADER) + 1:])


def test_the_task_names_the_receiver_and_its_address():
    body = task_message("do it", task_id="t1", attempt_id="a1", reply_to="hibernaut", reply_addr=ADDR,
                        schema_name="sde-report", schema={"type": "object"})
    assert header(body) == {"task_id": "t1", "attempt_id": "a1", "reply_to": "hibernaut", "reply_addr": ADDR,
                            "schema": "sde-report"}
    assert 'SendMessage to "hibernaut"' in body
    assert f'to "{ADDR}"' in body
    assert "not yet read by its Claude" in body


def test_a_resend_names_both_too():
    body = resend_message("it is not JSON", task_id="t1", attempt_id="a1", reply_to="hibernaut", reply_addr=ADDR,
                          tries_left=2)
    assert header(body)["reply_addr"] == ADDR
    assert 'SendMessage to "hibernaut"' in body
    assert f'"{ADDR}"' in body
