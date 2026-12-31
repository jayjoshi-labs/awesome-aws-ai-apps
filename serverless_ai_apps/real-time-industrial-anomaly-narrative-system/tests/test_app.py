import base64
import io
import json
import os
import sys
from unittest import mock

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import app  # noqa: E402


class AlreadyExists(Exception):
    pass


def record(data, arrived_at=1000.0):
    raw = data if isinstance(data, bytes) else json.dumps(data).encode()
    return {"kinesis": {"data": base64.b64encode(raw).decode(), "approximateArrivalTimestamp": arrived_at}}


@pytest.fixture
def client(monkeypatch):
    fake = mock.MagicMock()
    fake.exceptions.ExecutionAlreadyExists = AlreadyExists
    monkeypatch.setattr(app.boto3, "client", lambda name, **kwargs: fake)
    monkeypatch.setenv("STATE_MACHINE_ARN", "arn:sm")
    monkeypatch.delenv("SENSOR_LIMITS", raising=False)
    return fake


def bedrock_reply(content, stop_reason="end_turn"):
    return {"body": io.BytesIO(json.dumps({"content": content, "stop_reason": stop_reason}).encode())}


def test_score():
    limits = {"vibration": [0, 5], "temperature": [10, 80]}
    assert app.score_reading({"vibration": 2.5}, limits) == (0.0, [])
    assert app.score_reading({"vibration": 5}, limits) == (1.0, [])
    score, reasons = app.score_reading({"vibration": 7.5, "temperature": 45}, limits)
    assert score == 2.0 and len(reasons) == 1 and "vibration" in reasons[0]
    assert app.score_reading({"vibration": "9", "temperature": float("nan")}, limits) == (0.0, [])


def test_detect_starts_workflow_only_for_anomalies(client):
    counts = app.detect_handler({"Records": [
        record({"sensor_id": "a", "vibration": 1}),
        record({"sensor_id": "b\n\u00e9" * 50, "vibration": 9}),
        record(b"not json"), record(b"\xff\xfe"), record([1]), record({"vibration": 9}),
    ]})
    assert counts == {"readings": 6, "invalid": 4, "anomalies": 1, "started": 1}
    call = client.start_execution.call_args.kwargs
    incident = json.loads(call["input"])
    assert len(call["name"]) <= 80
    assert len(incident["subject"]) <= 100 and incident["subject"].isascii() and incident["subject"].isprintable()


def test_repeat_alerts_share_a_name_within_the_window(client):
    names = [app.execution_name("a", t, 600) for t in (600, 1199, 1200)]
    assert names[0] == names[1] != names[2]
    assert app.execution_name("a b", 0, 600) != app.execution_name("a-b", 0, 600)
    client.start_execution.side_effect = AlreadyExists
    assert app.detect_handler({"Records": [record({"sensor_id": "a", "vibration": 9})]})["started"] == 0


def test_narrate_skips_thinking_blocks(client):
    client.invoke_model.return_value = bedrock_reply(
        [{"type": "thinking", "thinking": ""}, {"type": "text", "text": " Bearing wear. "}])
    incident = {"reading": {"sensor_id": "a", "note": "{x}"}, "reasons": ["vibration is 9"]}
    assert app.narrate_handler(incident) == "Bearing wear."
    body = json.loads(client.invoke_model.call_args.kwargs["body"])
    assert "vibration is 9" in body["messages"][0]["content"]


@pytest.mark.parametrize("content,stop", [([], "refusal"), ([{"type": "text", "text": "par"}], "max_tokens")])
def test_narrate_raises_without_a_complete_reply(client, content, stop):
    client.invoke_model.return_value = bedrock_reply(content, stop)
    with pytest.raises(RuntimeError):
        app.narrate_handler({"reading": {}, "reasons": []})


def test_cli_score(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["app.py", "score", '{"sensor_id": "a", "vibration": 7.8}'])
    app.main()
    assert "ANOMALY" in capsys.readouterr().out
