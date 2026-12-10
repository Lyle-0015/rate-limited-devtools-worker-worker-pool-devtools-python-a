"""Rate-limited developer-tools worker backed by Infrai queue endpoints."""
from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from typing import Any, Callable

import requests


class InfraiError(RuntimeError):
    def __init__(self, code: str, detail: Any, status: int):
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.status = status


class InfraiQueue:
    """Small typed boundary for the three queue operations used by this service."""

    def __init__(self, api_key: str | None = None, session: requests.Session | None = None,
                 queue_name: str | None = None):
        self.api_key = api_key or os.environ["INFRAI_API_KEY"]
        self.queue_name = queue_name or os.environ["INFRAI_QUEUE"]
        self.session = session or requests.Session()
        self.base_url = "https://api.infrai.cc"

    def _request(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        delay = 1.0
        for attempt in range(4):
            response = self.session.post(
                f"{self.base_url}{path}",
                json=payload,
                headers={"Authorization": f"Bearer {self.api_key}"},
                timeout=30,
            )
            envelope = response.json()
            if response.status_code == 429 and attempt < 3:
                retry_after = response.headers.get("Retry-After")
                time.sleep(float(retry_after) if retry_after else delay)
                delay *= 2
                continue
            if not envelope.get("ok"):
                error = envelope.get("error") or {}
                raise InfraiError(str(error.get("code", "REQUEST_REJECTED")), error, response.status_code)
            if response.status_code >= 500:
                raise RuntimeError(f"queue transport status {response.status_code}")
            return envelope.get("data") or {}
        raise RuntimeError("queue request retry budget exhausted")

    def publish(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("/v1/queue/publish", {"queue": self.queue_name, "payload": payload})

    def consume(self, max_messages: int, visibility_timeout: int) -> dict[str, Any]:
        return self._request(
            "/v1/queue/consume",
            {"queue": self.queue_name, "max_messages": max_messages, "visibility_timeout": visibility_timeout},
        )

    def ack(self, message_id: str) -> dict[str, Any]:
        return self._request("/v1/queue/ack", {"queue": self.queue_name, "message_id": message_id})


@dataclass(frozen=True)
class BuildEvent:
    event_id: str
    repository: str
    commit: str
    operation: str

    def payload(self) -> dict[str, str]:
        return {
            "event_id": self.event_id,
            "repository": self.repository,
            "commit": self.commit,
            "operation": self.operation,
        }


def should_release(event: BuildEvent) -> bool:
    """Only a green release operation is allowed to move the release state."""
    return event.operation == "release"


def process_once(queue: InfraiQueue, handle: Callable[[BuildEvent], None]) -> int:
    """Consume one batch, process each event, and ack only completed work."""
    data = queue.consume(max_messages=10, visibility_timeout=60)
    messages = data.get("messages") or data.get("items") or []
    completed = 0
    for message in messages:
        raw = message.get("payload") or {}
        event = BuildEvent(
            event_id=str(raw["event_id"]),
            repository=str(raw["repository"]),
            commit=str(raw["commit"]),
            operation=str(raw["operation"]),
        )
        handle(event)
        queue.ack(str(message["message_id"]))
        completed += 1
    return completed


def enqueue_release(queue: InfraiQueue, repository: str, commit: str, event_id: str) -> dict[str, Any]:
    event = BuildEvent(event_id, repository, commit, "release")
    return queue.publish(event.payload())


def print_diagnostic(event: BuildEvent) -> None:
    decision = "release-approved" if should_release(event) else "build-recorded"
    print(json.dumps({"event_id": event.event_id, "repository": event.repository, "decision": decision}))


if __name__ == "__main__":
    client = InfraiQueue()
    print("processed", process_once(client, print_diagnostic))
