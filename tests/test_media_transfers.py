import asyncio
import hashlib
import time
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace

import httpx
import pytest

from app.config import Config
from app.media_transfers import MediaTransfers
from app.storage import (
    NewPlatformEvent,
    PendingResult,
    PlatformOperation,
    SQLiteStorage,
)
from app.telegram.media import KINDS, extract_media
from app.telegram.operations import TelegramOperationsClient


@pytest.fixture
async def setup(tmp_path):
    storage = SQLiteStorage(tmp_path / "adapter.db")
    await storage.initialize()
    config = Config(
        server_api="http://backend.test",
        bot_token="test-bot-token",
        data_dir=tmp_path,
        log_level="INFO",
    )
    app = SimpleNamespace(storage=storage, config=config)

    async def complete(operation, *, status, result, error):
        await storage.complete_operation_with_result(
            PendingResult(
                result_id=str(uuid.uuid4()),
                operation_id=operation.operation_id,
                schema_version=1,
                platform="telegram",
                status=status,
                result=result,
                error=error,
                completed_at=datetime.now(UTC).isoformat(),
                delivery_status="pending",
            )
        )

    app._complete_with_result = complete
    yield app
    await storage.close()


async def inbound_job(app, *, size=3, update_id=1):
    event = NewPlatformEvent(
        event_id=f"telegram:{update_id}",
        telegram_update_id=update_id,
        partition_key="1",
        received_at=time.time(),
        migrate_to_partition=None,
        envelope={
            "payload": {
                "update_id": update_id,
                "message": {"document": {"file_id": "a", "file_size": size}},
            }
        },
    )
    await app.storage.store_telegram_updates([event], update_id + 1)
    return event


def handlers(*, oversize=False, fail_first_start=False):
    calls = []
    starts = 0

    def handle(request):
        nonlocal starts
        calls.append(request)
        path = request.url.path
        if request.url.host != "backend.test":
            assert "authorization" not in request.headers
        if path.endswith("/resolve/"):
            return httpx.Response(
                200,
                json={
                    "data": {
                        "attachment": {"status": "waiting"},
                        "max_bytes": 10_000_000,
                    }
                },
            )
        if path.endswith("/start/"):
            starts += 1
            if fail_first_start and starts == 1:
                return httpx.Response(503)
            return httpx.Response(
                200,
                json={
                    "data": {
                        "attachment": {"status": "uploading", "file_id": "123"},
                        "upload": {
                            "url": "https://s3.test/upload",
                            "fields": {"key": "staging"},
                        },
                    }
                },
            )
        if path.endswith("/complete/") or path.endswith("/failure/"):
            return httpx.Response(
                200, json={"data": {"attachment": {"status": "ready"}}}
            )
        if path.endswith("/getFile"):
            return httpx.Response(
                200, json={"ok": True, "result": {"file_path": "documents/a.txt"}}
            )
        if request.url.host == "api.telegram.org":
            return httpx.Response(
                200, content=b"x" * 10_000_001 if oversize else b"abc"
            )
        if request.url.host == "s3.test":
            return httpx.Response(204)
        raise AssertionError(path)

    return handle, calls


async def claim_inbound(app):
    await app.storage.mark_platform_event_delivered(
        "telegram:1", now=time.time(), http_status=202
    )
    return await app.storage.claim_media(time.time())


async def test_media_is_atomic_with_event_and_waits_for_backend_ack(setup):
    app = setup
    event = await inbound_job(app)
    await app.storage.store_telegram_updates([event], 2)
    assert await app.storage.claim_media(time.time()) is None
    job = await claim_inbound(app)
    assert job["payload"]["kind"] == "document" and job["payload"]["update_id"] == 1
    assert await app.storage.claim_media(time.time()) is None
    assert await app.storage.get_telegram_offset() == 2


async def test_incoming_transfer_runs_full_protocol_without_forwarding_auth(setup):
    app = setup
    await inbound_job(app)
    handler, calls = handlers()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        worker = MediaTransfers(
            app, SimpleNamespace(adapter_token="adapter-secret"), client=client
        )
        await worker.run_one(await claim_inbound(app))
    assert any(r.url.path.endswith("/complete/") for r in calls)
    assert await app.storage.claim_media(time.time() + 100) is None


async def test_unknown_download_size_is_bounded_and_reported(setup):
    app = setup
    await inbound_job(app, size=None)
    handler, calls = handlers(oversize=True)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        worker = MediaTransfers(
            app, SimpleNamespace(adapter_token="adapter-secret"), client=client
        )
        await worker.run_one(await claim_inbound(app))
    assert any(
        r.url.path.endswith("/failure/") and b"file_too_large" in r.content
        for r in calls
    )
    assert not any(r.url.host == "s3.test" for r in calls)


async def test_download_retry_does_not_block_normal_event_delivery(setup):
    app = setup
    await inbound_job(app)
    handler, calls = handlers(fail_first_start=True)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        worker = MediaTransfers(
            app, SimpleNamespace(adapter_token="adapter-secret"), client=client
        )
        await worker.run_one(await claim_inbound(app))
        await inbound_job(app, update_id=2)
        assert await app.storage.mark_platform_event_delivered(
            "telegram:2", now=time.time(), http_status=202
        )
        job = await app.storage.claim_media(time.time() + 100)
        assert job["source_id"] == "telegram:1" and job["attempts"] == 2
        await worker.run_one(job)
    assert any(r.url.path.endswith("/complete/") for r in calls)


async def test_restart_recovers_download_but_never_replays_started_send(setup):
    app = setup
    await inbound_job(app)
    await claim_inbound(app)
    operation = PlatformOperation(
        operation_id=str(uuid.uuid4()),
        schema_version=1,
        platform="telegram",
        operation_type="send_file",
        payload={},
        status="received",
        received_at=datetime.now(UTC).isoformat(),
    )
    await app.storage.store_platform_operation(operation)
    assert await app.storage.claim_next_platform_operation() is None
    await app.storage.begin_file_send(operation.operation_id)
    await app.storage.close()
    await app.storage.initialize()
    await app.storage.mark_executing_operations_unknown()
    recovered = await app.storage.claim_media(time.time())
    assert recovered["direction"] == "inbound"
    reporting = await app.storage.claim_media(time.time())
    assert reporting["direction"] == "outbound"
    assert (
        await app.storage.get_platform_operation(reporting["source_id"])
    ).status == "execution_unknown"


@pytest.mark.parametrize("status,unknown", [(200, False), (500, True)])
async def test_outgoing_file_uses_separate_executor_and_preserves_ambiguity(
    setup, status, unknown
):
    app = setup
    operation = PlatformOperation(
        operation_id=str(uuid.uuid4()),
        schema_version=1,
        platform="telegram",
        operation_type="send_file",
        payload={"kind": "document", "chat_id": "551"},
        status="received",
        received_at=datetime.now(UTC).isoformat(),
    )
    await app.storage.store_platform_operation(operation)
    assert await app.storage.claim_next_platform_operation() is None

    def handle(request):
        if request.url.host == "backend.test":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "file": {
                            "url": "https://s3.test/file",
                            "size": 3,
                            "sha256": hashlib.sha256(b"abc").hexdigest(),
                            "filename": "file.txt",
                            "content_type": "text/plain",
                        }
                    }
                },
            )
        if request.url.host == "s3.test":
            return httpx.Response(200, content=b"abc")
        assert request.url.path.endswith("/sendDocument")
        return httpx.Response(
            status,
            json={
                "ok": status == 200,
                "result": {
                    "message_id": 9,
                    "chat": {"id": 551},
                    "document": {"file_id": "sent-file"},
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        app._telegram_operations_client = TelegramOperationsClient(
            "test-bot-token", client=client
        )
        worker = MediaTransfers(
            app, SimpleNamespace(adapter_token="adapter-secret"), client=client
        )
        await worker.run_one(await app.storage.claim_media(time.time()))
    stored = await app.storage.get_platform_operation(operation.operation_id)
    assert stored.status == ("execution_unknown" if unknown else "completed")
    assert len(await app.storage.list_pending_results()) == (0 if unknown else 1)
    assert await app.storage.claim_media(time.time() + 100) is None


async def test_workers_bound_concurrency_and_leave_normal_commands_available(setup):
    app = setup
    for update_id in range(1, 5):
        await inbound_job(app, update_id=update_id)
        await app.storage.mark_platform_event_delivered(
            f"telegram:{update_id}", now=time.time(), http_status=202
        )
    entered, release, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()
    active = maximum = completed = 0

    async def blocked(job):
        nonlocal active, maximum, completed
        active += 1
        maximum = max(maximum, active)
        if active == 2:
            entered.set()
        await release.wait()
        active -= 1
        completed += 1
        if completed == 4:
            finished.set()

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda req: httpx.Response(200))
    ) as client:
        worker = MediaTransfers(
            app, SimpleNamespace(adapter_token="adapter-secret"), client=client
        )
        worker.inbound = blocked
        task = asyncio.create_task(worker.run())
        try:
            await asyncio.wait_for(entered.wait(), 3)
            operation = PlatformOperation(
                operation_id=str(uuid.uuid4()),
                schema_version=1,
                platform="telegram",
                operation_type="send_message",
                payload={},
                status="received",
                received_at=datetime.now(UTC).isoformat(),
            )
            await app.storage.store_platform_operation(operation)
            assert (
                await app.storage.claim_next_platform_operation()
            ).operation_id == operation.operation_id
            release.set()
            await asyncio.wait_for(finished.wait(), 3)
            assert maximum == 2
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task


@pytest.mark.parametrize("kind", KINDS)
def test_extract_supported_types_and_animation_document_precedence(kind):
    media = {"file_id": "id", "file_unique_id": "unique", "file_size": 10}
    data = {
        kind: [
            {**media, "width": 10, "height": 20},
            {**media, "file_id": "larger", "width": 100, "height": 200},
        ]
        if kind == "photo"
        else media
    }
    if kind == "animation":
        data["document"] = {"file_id": "same-animation-as-document"}
    result = extract_media(data)
    assert result["kind"] == kind
    if kind == "photo":
        assert result["platform_file_id"] == "larger"


async def test_failed_outbound_job_insert_rolls_back_operation_before_ack(
    setup, monkeypatch
):
    app = setup
    operation = PlatformOperation(
        operation_id=str(uuid.uuid4()),
        schema_version=1,
        platform="telegram",
        operation_type="send_file",
        payload={},
        status="received",
        received_at=datetime.now(UTC).isoformat(),
    )

    def fail(*args):
        raise RuntimeError("simulated queue write failure")

    monkeypatch.setattr(app.storage, "_enqueue_outbound_media", fail)
    with pytest.raises(RuntimeError):
        await app.storage.store_platform_operation(operation)
    assert await app.storage.get_platform_operation(operation.operation_id) is None
