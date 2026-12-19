import base64
import json
from importlib import import_module
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from PIL import Image

pytest.importorskip("openai")
agent_module = import_module("issue_intelligence_platform.screenshot_agent")

REPORT = {
    "summary": "Upload failed",
    "observed_behavior": "The upload failed after selecting sample.png.",
    "visible_evidence": "The form shows HTTP 413 below the upload button.",
    "open_questions": ["What is the allowed file size?"],
}
SCREENSHOT = "data:image/png;base64,example"


def completion(*, content=None, calls=None):
    return SimpleNamespace(
        choices=[
            SimpleNamespace(
                finish_reason="tool_calls" if calls else "stop",
                message=SimpleNamespace(content=content, tool_calls=calls),
            )
        ]
    )


def tool_call(arguments, name="save_bug_report"):
    return SimpleNamespace(
        type="function",
        function=SimpleNamespace(name=name, arguments=arguments),
    )


@pytest.mark.parametrize("suffix", ["png", "jpg"])
def test_image_is_encoded_without_metadata(tmp_path, suffix):
    source = tmp_path / f"test.{suffix}"
    exif = Image.Exif()
    exif[0x010E] = "private comment"
    Image.new("RGB", (2000, 1200), "red").save(source, exif=exif)
    prefix, payload = agent_module.image_data_url(source).split(",", 1)
    assert prefix == "data:image/png;base64"
    with Image.open(BytesIO(base64.b64decode(payload))) as prepared:
        assert prepared.size == (1600, 960)
        assert not prepared.getexif()


def test_ask_sends_image_and_cannot_write(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    client = Mock()
    create = client.chat.completions.create
    create.return_value = completion(content="The error is below the upload button.")
    agent = agent_module.ScreenshotAgent(client, SCREENSHOT)

    assert (
        agent.run("Where is the error?")
        == create.return_value.choices[0].message.content
    )

    request = create.call_args.kwargs
    assert request["model"] == "bonsai2-27b"
    assert request["messages"][-1]["content"][1]["image_url"]["url"] == SCREENSHOT
    assert "tools" not in request
    assert not (tmp_path / "results").exists()


def test_report_uses_tool_and_persists_unique_markdown(tmp_path):
    client = Mock()
    create = client.chat.completions.create
    create.side_effect = [
        completion(content="There is an HTTP 413 error."),
        completion(calls=[tool_call(json.dumps(REPORT))]),
        completion(calls=[tool_call(json.dumps(REPORT))]),
    ]
    agent = agent_module.ScreenshotAgent(client, SCREENSHOT)

    agent.run("Where is the error?")
    first = agent.run("Save the report", report_dir=tmp_path)
    second = agent.run("Save another report", report_dir=tmp_path)

    request = create.call_args_list[1].kwargs
    assert request["tools"][0]["function"]["name"] == "save_bug_report"
    assert request["messages"][-2]["content"] == "There is an HTTP 413 error."
    assert first != second
    assert first.parent == second.parent == tmp_path.resolve()
    report = first.read_text(encoding="utf-8")
    assert "## Summary\n\nUpload failed" in report
    assert REPORT["visible_evidence"] in report
    assert REPORT["open_questions"][0] in report


@pytest.mark.parametrize(
    "calls",
    [
        [],
        [tool_call("not json")],
        [tool_call(json.dumps({**REPORT, "path": "../other.md"}))],
        [tool_call(json.dumps(REPORT), name="different_tool")],
        [tool_call(json.dumps(REPORT)), tool_call(json.dumps(REPORT))],
    ],
)
def test_invalid_tool_calls_do_not_save(tmp_path, calls):
    client = Mock()
    client.chat.completions.create.return_value = completion(calls=calls)
    agent = agent_module.ScreenshotAgent(client, SCREENSHOT)

    with pytest.raises(ValueError):
        agent.run("Save the draft", report_dir=tmp_path)

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("fenced", [False, True])
def test_similar_passes_only_matching_incidents_to_generator(fenced):
    client = Mock()
    create = client.chat.completions.create
    evidence = json.dumps(
        {
            "http_status": 413,
            "action": "Upload a file",
            "visible_text": "HTTP 413: File too large",
        }
    )
    if fenced:
        evidence = f"```json\n{evidence}\n```"
    create.side_effect = [
        completion(content=evidence),
        completion(content="INC-017 describes a file that was too large."),
    ]
    agent = agent_module.ScreenshotAgent(client, SCREENSHOT)

    answer = agent.find_similar("What helped previously?")

    assert "INC-017" in answer
    assert "INC-022" not in answer
    first, second = [call.kwargs for call in create.call_args_list]
    assert first["messages"][-1]["content"][1]["image_url"]["url"] == SCREENSHOT
    context = json.loads(second["messages"][-1]["content"])
    assert context["question"] == "What helped previously?"
    assert context["screenshot_evidence"]["http_status"] == 413
    assert [row["id"] for row in context["retrieved_incidents"]] == ["INC-017"]
    assert context["retrieved_incidents"][0]["resolution"]
    assert "tools" not in second


def test_similar_without_match_skips_answer_generation():
    client = Mock()
    create = client.chat.completions.create
    create.return_value = completion(
        content='{"http_status": 401, "action": "sign in", "visible_text": "Unauthorized"}'
    )
    agent = agent_module.ScreenshotAgent(client, SCREENSHOT)

    assert agent.find_similar("Find a previous incident.") == agent_module.NO_INCIDENTS
    create.assert_called_once()


def test_similar_uses_word_matches_without_http_status():
    client = Mock()
    create = client.chat.completions.create
    create.side_effect = [
        completion(
            content=json.dumps(
                {
                    "http_status": None,
                    "action": "Attach a document",
                    "visible_text": "Unsupported file format",
                }
            )
        ),
        completion(content="INC-046 describes an unsupported attachment."),
    ]
    agent = agent_module.ScreenshotAgent(client, SCREENSHOT)

    assert "INC-046" in agent.find_similar("Find a previous incident.")
    context = json.loads(create.call_args.kwargs["messages"][-1]["content"])
    assert [row["id"] for row in context["retrieved_incidents"]] == ["INC-046"]


@pytest.mark.parametrize("mode", ["flag", "command"])
def test_similar_cli_supports_an_empty_catalog(tmp_path, monkeypatch, capsys, mode):
    catalog = tmp_path / "empty.json"
    catalog.write_text("[]", encoding="utf-8")
    screenshot = tmp_path / "example.png"
    Image.new("RGB", (4, 4), "white").save(screenshot)
    argv = ["screenshot_agent", str(screenshot), "--incidents", str(catalog)]
    if mode == "flag":
        argv += ["--similar", "Find a previous incident."]
    else:
        commands = iter(["/similar", "/exit"])
        monkeypatch.setattr("builtins.input", lambda _: next(commands))
    monkeypatch.setattr("sys.argv", argv)
    monkeypatch.setenv(agent_module.KEY_NAME, "test-key")
    openai = Mock()
    client = Mock()
    openai.return_value.__enter__ = Mock(return_value=client)
    openai.return_value.__exit__ = Mock(return_value=False)
    monkeypatch.setattr(agent_module, "OpenAI", openai)

    assert agent_module.main() == 0
    assert agent_module.NO_INCIDENTS in capsys.readouterr().out
    client.chat.completions.create.assert_not_called()
