from telemetry import clip_message


def test_clip_message_collapses_newlines_and_truncates() -> None:
    assert clip_message("line1\n  line2  \n\nline3", limit=50) == "line1 line2 line3"
    clipped = clip_message("a" * 30, limit=10)
    assert len(clipped) == 10
    assert clipped.endswith("…")
