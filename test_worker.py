from worker import BuildEvent, process_once, should_release
import pytest


class FakeQueue:
    def __init__(self):
        self.acked = []

    def consume(self, max_messages, visibility_timeout):
        assert (max_messages, visibility_timeout) == (10, 60)
        return {"messages": [{"message_id": "m-1", "payload": {
            "event_id": "evt-7", "repository": "payments-api",
            "commit": "abc123", "operation": "release",
        }}]}

    def ack(self, message_id):
        self.acked.append(message_id)
        return {}


def test_release_decision_is_visible_and_message_is_acked():
    event = BuildEvent("evt-7", "payments-api", "abc123", "release")
    assert should_release(event)
    queue = FakeQueue()
    seen = []
    assert process_once(queue, seen.append) == 1
    assert seen == [event]
    assert queue.acked == ["m-1"]


def test_build_event_does_not_release():
    assert not should_release(BuildEvent("evt-8", "payments-api", "abc124", "build"))


def test_queue_requests_include_configured_queue():
    from worker import InfraiQueue

    class Session:
        def __init__(self):
            self.calls = []

        def post(self, url, json, headers, timeout):
            self.calls.append((url, json))
            class Response:
                status_code = 200
                def json(self):
                    return {"ok": True, "data": {}}
            return Response()

    session = Session()
    queue = InfraiQueue(api_key="test-key", session=session, queue_name="builds")
    queue.publish({"event_id": "evt-7"})
    queue.consume(10, 60)
    queue.ack("m-1")
    assert session.calls == [
        ("https://api.infrai.cc/v1/queue/publish", {"queue": "builds", "payload": {"event_id": "evt-7"}}),
        ("https://api.infrai.cc/v1/queue/consume", {"queue": "builds", "max_messages": 10, "visibility_timeout": 60}),
        ("https://api.infrai.cc/v1/queue/ack", {"queue": "builds", "message_id": "m-1"}),
    ]


@pytest.mark.parametrize("retry_after, expected", [(None, [1.0, 2.0, 4.0]), ("3", [3.0, 3.0, 3.0])])
@pytest.mark.parametrize("exhausted", [False, True])
def test_rate_limit_error_envelopes_retry(monkeypatch, retry_after, expected, exhausted):
    from worker import InfraiError, InfraiQueue

    sleeps = []
    monkeypatch.setattr("worker.time.sleep", sleeps.append)

    class Response:
        def __init__(self, status):
            self.status_code = status
            self.headers = {"Retry-After": retry_after} if retry_after else {}

        def json(self):
            if self.status_code == 429:
                return {"ok": False, "error": {"code": "RATE_LIMITED"}}
            return {"ok": True, "data": {"messages": []}}

    class Session:
        calls = 0

        def post(self, *args, **kwargs):
            self.calls += 1
            return Response(429 if exhausted or self.calls < 4 else 200)

    session = Session()
    queue = InfraiQueue(api_key="test-key", session=session, queue_name="builds")
    if exhausted:
        with pytest.raises(InfraiError) as error:
            queue.consume(10, 60)
        assert error.value.code == "RATE_LIMITED"
        assert error.value.status == 429
    else:
        assert queue.consume(10, 60) == {"messages": []}
    assert session.calls == 4
    assert sleeps == expected
