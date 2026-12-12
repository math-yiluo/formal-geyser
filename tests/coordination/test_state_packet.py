"""The runtime's state packet describes a task without relying on the agent's memory."""
from __future__ import annotations

from formal_geyser.coordination.runtime import state_packet
from formal_geyser.coordination.runtime.handoff import HandoffCheck

STATE = {
    "task": {"id": "task-1", "title": "Valuation bound", "revision": 2, "state": "active",
             "contract_file": "tasks/task-1/task.md"},
    "members": [{"name": "Worker 3 (you)", "role": "first executor"},
                {"name": "Worker 5", "role": "collaborator", "current": False}],
    "candidates": [{"id": "c-1", "kind": "lean.proof", "status": "staged", "validation": "accepted",
                    "review": "pending"}],
    "messages": {"human": 1, "peer": 0},
    "wait": None,
    "checkpoint": {"summary": "Proved the first case.\nSecond case open.", "next_action": "Stage the pair."},
}
HISTORY = {"files": [{"path": "Valuation/Bound.lean", "use": "edited"}],
           "replies": [{"text": "Compiling the second case."}],
           "errors": [{"operation": "stage", "code": "STALE_REVISION", "error": "Revise first"},
                      {"tool": "commandExecution", "exit_code": 1, "command": "grep -n sorry X.lean"}]}


def test_the_state_packet_lists_records_files_replies_and_errors(tmp_path):
    text = state_packet.render(state=STATE, history=HISTORY, reason="context", mode="aggressive", handoff=None)
    assert text.startswith("# State of task: Valuation bound\n")
    assert "the conversation's context grew large; rotation mode: aggressive" in text
    assert "- Contract: `tasks/task-1/task.md`" in text and "- Worker 5: collaborator (left)" in text
    assert "- `c-1` lean.proof: staged; machine validation accepted; review pending" in text
    assert "- 1 unread human messages; they arrive with your next input." in text
    assert "> Proved the first case.\n> Second case open." in text and "Next action: Stage the pair." in text
    assert "- `Valuation/Bound.lean` (edited)" in text and "> Compiling the second case." in text
    assert "- stage: STALE_REVISION (Revise first)" in text
    assert "- commandExecution: exit code 1 (grep -n sorry X.lean)" in text
    relative = state_packet.write(tmp_path, "task-1", text)
    assert relative == ".private/tasks/task-1/state.md"
    assert (tmp_path / relative).read_text(encoding="utf-8") == text


def test_the_listed_files_carry_their_sizes(tmp_path):
    # With its number of lines, a long file is seen to be one to open in part, not to read whole
    # on starting.
    workspace = tmp_path / "work"
    (workspace / "Valuation").mkdir(parents=True)
    (workspace / "Valuation" / "Bound.lean").write_bytes(b"theorem a : True := trivial\n" * 1240)
    (workspace / "Valuation" / "Open.lean").write_bytes(b"import Valuation.Bound\n-- no line break at the end")
    (workspace / "paper.pdf").write_bytes(b"%PDF\0\n\n\n")
    (tmp_path / "outside.lean").write_bytes(b"-- another worker's file\n")
    files = [{"path": "Valuation/Bound.lean", "use": "edited", "at": "t"},
             {"path": "Valuation/Open.lean", "use": "used in a command"},
             {"path": "paper.pdf", "use": "read"}, {"path": "../outside.lean", "use": "read"},
             {"path": str(tmp_path / "outside.lean"), "use": "read"}, {"path": "Valuation", "use": "read"},
             {"path": "gone/Missing.lean", "use": "read"}, {"use": "read"}]
    sized = state_packet.with_sizes(workspace, files)
    assert [item.get("lines") for item in sized] == [1240, 2, None, None, None, None, None, None]
    assert sized[0] == {**files[0], "lines": 1240} and "lines" not in files[0]
    text = state_packet.render(state=STATE, history={"files": sized[:3]}, reason="context", mode="aggressive",
                               handoff=None)
    assert ("## Files the earlier conversation worked with (most recent first)\n\n"
            "For lookup: open the part of a file that a step needs, by a search or a line range.\n\n"
            "- `Valuation/Bound.lean` (edited, 1,240 lines)\n"
            "- `Valuation/Open.lean` (used in a command, 2 lines)\n"
            "- `paper.pdf` (read)\n") in text


def test_an_unusable_handoff_is_named_and_an_empty_task_says_so():
    broken = HandoffCheck(".private/tasks/task-1/handoff.md", False, None, 0, ("The handoff file does not exist",))
    state = {**STATE, "candidates": [], "members": [], "messages": {}, "checkpoint": None}
    text = state_packet.render(state=state, history={}, reason="idle", mode="conservative", handoff=broken)
    assert ("**Your handoff file `.private/tasks/task-1/handoff.md` needs attention:** "
            "The handoff file does not exist.") in text
    assert "## Your candidates for this task\n\n- None." in text and "## Team" not in text
