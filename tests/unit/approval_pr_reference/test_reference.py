import pytest

from agent_runtime.adapters.executor_cli.approval_pr import question_pr


@pytest.mark.parametrize("question", ["重试合并PR #90 吗？", "重新合并 Acme/X#90？",
                                      "重试 https://github.com/acme/x/pull/90（PR #90）吗？"])
def test_a_question_identifies_one_pr_in_its_project(question):
    assert question_pr(question, "acme/x") == "https://github.com/acme/x/pull/90"


@pytest.mark.parametrize("question", ["调整 hb-task-90 吗？", "重试 PR other/project#90？", "合并 PR #90 和 PR #91？"])
def test_ambiguous_or_foreign_prs_are_left_alone(question):
    assert question_pr(question, "acme/x") == ""
