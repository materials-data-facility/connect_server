"""Budgeted fan-out and projected candidate listing regressions."""

import json

import pytest

from v2 import async_jobs
from v2.store import SqliteSubmissionStore


@pytest.fixture()
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("STORE_BACKEND", "sqlite")
    monkeypatch.setenv("SQLITE_PATH", str(tmp_path / "submissions.db"))
    monkeypatch.setenv("ASYNC_DISPATCH_MODE", "sqlite")
    monkeypatch.setenv("ASYNC_SQLITE_PATH", str(tmp_path / "jobs.db"))
    result = SqliteSubmissionStore()
    for name in "abcdefghijk":
        result.put_submission({
            "source_id": name, "version": "1", "status": "published",
            "dataset_mdata": {"latest": True},
            "title_description_embedding": [0.1] * 1536,
            "embedding_model": "old", "embedding_generated_at": "2025-01-01",
            "metadata_updated_at": "2026-01-01",
            "link_health": {"status": "ok", "checked_at": "2025-01-01"},
            "link_health_checked_at": "2025-01-01",
        })
    return result


def test_projected_listing_has_skip_fields_without_vector(store):
    rows = store.list_fanout_candidates()
    assert [row["source_id"] for row in rows] == list("abcdefghijk")
    assert all("title_description_embedding" not in row for row in rows)
    assert {"version", "status", "dataset_mdata", "embedding_model",
            "embedding_generated_at", "metadata_updated_at", "link_health",
            "link_health_checked_at"} <= rows[0].keys()


@pytest.mark.parametrize("job_type,record_job", [
    (async_jobs.JOB_DISPATCH_EMBEDDING_REBUILD, async_jobs.JOB_GENERATE_EMBEDDING),
    (async_jobs.JOB_LINK_HEALTH_SWEEP, async_jobs.JOB_LINK_HEALTH),
])
def test_budget_continuation_resumes_once(store, monkeypatch, job_type, record_job):
    sent = []
    continuations = []
    snapshots = []
    monkeypatch.setattr(async_jobs, "enqueue_embedding_job",
                        lambda source_id, version: sent.append((source_id, version)))
    monkeypatch.setattr(async_jobs, "enqueue_link_health_job",
                        lambda source_id, version: sent.append((source_id, version)))
    monkeypatch.setattr(async_jobs, "enqueue_snapshot_build_job",
                        lambda *args, **kwargs: snapshots.append(True) or {"queued": True})
    dispatcher = async_jobs.SqliteJobDispatcher()
    monkeypatch.setattr(dispatcher, "dispatch",
                        lambda kind, payload: continuations.append((kind, payload)) or {})
    monkeypatch.setattr(async_jobs, "get_job_dispatcher", lambda: dispatcher)
    ticks = iter([100] * 11 + [0])
    monkeypatch.setattr(async_jobs, "_fanout_clock", lambda: lambda: next(ticks))
    first = async_jobs.process_job(job_type, {"force": True})
    assert first["continued"] is True
    assert first["enqueued"] == 10
    assert first.get("snapshot_job", {}).get("enqueued") is not True
    requested_at = continuations[0][1].pop("requested_at", None)
    assert continuations == [(job_type, {"force": True, "start_after": ["j", "1"],
                                          "enqueued_so_far": 10})]
    # Only the embedding rebuild stamps its start, and the stamp rides the continuation.
    assert (requested_at is not None) == (record_job == async_jobs.JOB_GENERATE_EMBEDDING)
    if requested_at:
        continuations[0][1]["requested_at"] = requested_at
    monkeypatch.setattr(async_jobs, "_fanout_clock", lambda: lambda: 100)
    second = async_jobs.process_job(job_type, continuations[0][1])
    assert second["continued"] is False
    assert sent == [(name, "1") for name in "abcdefghijk"]
    assert snapshots == ([True] if record_job == async_jobs.JOB_GENERATE_EMBEDDING else [])


def test_sqs_batch_splits_and_retries_failed_entries_once(monkeypatch):
    import boto3

    class Client:
        def __init__(self):
            self.calls = []

        def send_message_batch(self, **kwargs):
            entries = kwargs["Entries"]
            self.calls.append(entries)
            if len(self.calls) == 1:
                return {"Failed": [{"Id": "2", "Code": "Throttled"}]}
            if len(self.calls) == 2:
                return {"Failed": [{"Id": "2", "Message": "still throttled"}]}
            return {"Failed": []}

    client = Client()
    monkeypatch.setattr(boto3, "client", lambda *args, **kwargs: client)
    dispatcher = async_jobs.SQSJobDispatcher("queue")
    jobs = [{"job_type": async_jobs.JOB_LINK_HEALTH,
             "payload": {"source_id": str(i), "version": "1"}} for i in range(12)]
    result = dispatcher.dispatch_batch(jobs)
    assert [len(call) for call in client.calls] == [10, 1, 2]
    assert result["enqueued"] == 11
    assert result["enqueue_failures"] == [
        {"source_id": "2", "version": "1", "error": "still throttled"}]
    assert json.loads(client.calls[0][0]["MessageBody"])["job_type"] == async_jobs.JOB_LINK_HEALTH


def test_template_worker_dispatches_through_sqs():
    from pathlib import Path

    template = (Path(__file__).parents[1] / "template.yaml").read_text()
    worker = template.split("  AsyncWorkerFunction:", 1)[1].split("\n  HttpApi:", 1)[0]
    assert 'ASYNC_DISPATCH_MODE: !If [IsDevAuth, "inline", "sqs"]' in worker
    assert "ASYNC_QUEUE_URL: !Ref AsyncJobsQueue" in worker
    assert "- sqs:SendMessage\n            Resource: !GetAtt AsyncJobsQueue.Arn" in worker


class _RecordingSQS:
    def __init__(self):
        self.sent = []

    def send_message(self, **kwargs):
        self.sent.append(kwargs)
        return {"MessageId": str(len(self.sent))}

    def send_message_batch(self, **kwargs):
        self.sent.extend({"QueueUrl": kwargs["QueueUrl"], "MessageBody": entry["MessageBody"]}
                         for entry in kwargs["Entries"])
        return {"Failed": []}


@pytest.fixture()
def sqs(store, monkeypatch):
    import boto3

    client = _RecordingSQS()
    monkeypatch.setattr(boto3, "client", lambda *args, **kwargs: client)
    monkeypatch.setenv("ASYNC_DISPATCH_MODE", "sqs")
    monkeypatch.setenv("ASYNC_QUEUE_URL", "queue")
    monkeypatch.setattr(async_jobs, "_fanout_clock", lambda: lambda: 100)
    return client


def _messages(client):
    return [json.loads(item["MessageBody"]) for item in client.sent]


def test_sqs_rebuild_queues_record_jobs_then_a_waiting_snapshot(store, sqs):
    result = async_jobs.process_job(async_jobs.JOB_DISPATCH_EMBEDDING_REBUILD, {"force": True})
    messages = _messages(sqs)
    assert result["enqueued"] == 11
    assert [m["job_type"] for m in messages] == (
        [async_jobs.JOB_GENERATE_EMBEDDING] * 11 + [async_jobs.JOB_BUILD_EMBEDDING_SNAPSHOT])
    wait = messages[-1]["payload"]["await_embeddings"]
    assert wait["force"] is True and wait["requested_at"]


def test_sqs_snapshot_defers_while_embeddings_are_pending(store, sqs, monkeypatch):
    built = []
    monkeypatch.setattr("v2.embedding_snapshot.build_snapshot",
                        lambda: built.append(True) or {"success": True})
    wait = {"requested_at": "2030-01-01T00:00:00Z", "force": True}

    deferred = async_jobs.process_job(async_jobs.JOB_BUILD_EMBEDDING_SNAPSHOT,
                                      {"await_embeddings": wait})
    assert deferred == {"success": True, "deferred": True, "attempt": 1,
                        "pending_embeddings": 11}
    assert built == []
    assert sqs.sent[-1]["DelaySeconds"] == async_jobs.SNAPSHOT_WAIT_SECONDS
    assert _messages(sqs)[-1]["payload"]["await_embeddings"]["attempt"] == 1

    # Once every record carries an embedding newer than the request, it builds.
    from v2.embeddings import EMBEDDING_MODEL
    for name in "abcdefghijk":
        store.update_embedding(name, "1", [0.2] * 1536, EMBEDDING_MODEL)
    wait["requested_at"] = "2000-01-01T00:00:00Z"
    assert async_jobs.process_job(async_jobs.JOB_BUILD_EMBEDDING_SNAPSHOT,
                                  {"await_embeddings": wait}) == {"success": True}
    assert built == [True]


def test_sqs_snapshot_builds_after_the_wait_cap(store, sqs, monkeypatch):
    built = []
    monkeypatch.setattr("v2.embedding_snapshot.build_snapshot",
                        lambda: built.append(True) or {"success": True})
    wait = {"requested_at": "2030-01-01T00:00:00Z", "force": True,
            "attempt": async_jobs.SNAPSHOT_MAX_WAITS}
    async_jobs.process_job(async_jobs.JOB_BUILD_EMBEDDING_SNAPSHOT, {"await_embeddings": wait})
    assert built == [True]
    assert sqs.sent == []


def test_limited_rebuild_and_manual_snapshot_do_not_wait(store, sqs):
    async_jobs.process_job(async_jobs.JOB_DISPATCH_EMBEDDING_REBUILD, {"force": True, "limit": 3})
    snapshot = _messages(sqs)[-1]
    assert snapshot["job_type"] == async_jobs.JOB_BUILD_EMBEDDING_SNAPSHOT
    assert snapshot["payload"] == {}
    assert "DelaySeconds" not in sqs.sent[-1]


def test_sqs_snapshot_stops_waiting_when_pending_stops_falling(store, sqs, monkeypatch):
    built = []
    monkeypatch.setattr("v2.embedding_snapshot.build_snapshot",
                        lambda: built.append(True) or {"success": True})
    wait = {"requested_at": "2030-01-01T00:00:00Z", "force": True}
    for _ in range(async_jobs.SNAPSHOT_MAX_STALLED_WAITS + 1):
        result = async_jobs.process_job(async_jobs.JOB_BUILD_EMBEDDING_SNAPSHOT,
                                        {"await_embeddings": wait})
        if not result.get("deferred"):
            break
        wait = _messages(sqs)[-1]["payload"]["await_embeddings"]
    assert built == [True]
    assert wait["attempt"] == async_jobs.SNAPSHOT_MAX_STALLED_WAITS
