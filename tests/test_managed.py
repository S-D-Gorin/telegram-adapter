import uuid

import httpx
import pytest

from app.config import ConfigError, load_config
from app.managed import ManagedRuntimeClient, ManagedRuntimeError
from app.storage.sqlite import SQLiteStorage


def config(tmp_path):
    return load_config({
        "SERVER_API": "https://guardian.example.test", "BOT_TOKEN": "123:telegram-secret",
        "DATA_DIR": str(tmp_path), "MANAGED_ADAPTER_ID": str(uuid.uuid4()),
        "MANAGED_ADAPTER_TOKEN": "managed-secret",
    })


def test_managed_config_requires_both_credentials_and_redacts_token(tmp_path):
    with pytest.raises(ConfigError):
        load_config({"SERVER_API": "https://guardian.example.test", "BOT_TOKEN": "test", "MANAGED_ADAPTER_ID": str(uuid.uuid4())})
    value = config(tmp_path)
    assert "managed-secret" not in repr(value)
    assert "telegram-secret" not in repr(value)
    assert "managed-secret" not in str(value.safe_details())


async def test_managed_identity_is_durable_and_refuses_other_volume_owner(tmp_path):
    value = config(tmp_path)
    storage = SQLiteStorage(value.database_path)
    await storage.initialize()
    first = await storage.initialize_managed_identity(value.managed_adapter_id, value.managed_adapter_token)
    assert first.pairing_status == "active"
    await storage.close()
    await storage.initialize()
    second = await storage.initialize_managed_identity(value.managed_adapter_id, value.managed_adapter_token)
    assert second == first
    with pytest.raises(ValueError, match="conflicts"):
        await storage.initialize_managed_identity(str(uuid.uuid4()), "other-token")
    assert (await storage.get_or_create_identity())[0] == first
    rotated = await storage.initialize_managed_identity(value.managed_adapter_id, "rotated-secret")
    assert rotated.adapter_id == first.adapter_id
    assert rotated.created_at == first.created_at
    assert rotated.adapter_token == "rotated-secret"
    await storage.close()


async def test_application_does_not_poll_before_managed_claim_is_accepted(tmp_path, monkeypatch):
    import asyncio
    from app.application import Application

    attempted = asyncio.Event()

    class RejectedRuntime:
        async def initialize(self):
            attempted.set()
            raise ManagedRuntimeError("managed_runtime_rejected")

        async def close(self):
            pass

    monkeypatch.setattr("app.application.ManagedRuntimeClient", lambda config: RejectedRuntime())
    application = Application(config(tmp_path))
    await application.start()
    await asyncio.wait_for(attempted.wait(), timeout=1)
    assert application._polling_task is None
    assert application._commands_task is None
    await application.stop()


async def test_handshake_checks_identity_before_polling_and_reports_readiness(tmp_path):
    calls = []

    def handle(request):
        calls.append(request)
        if request.url.host == "api.telegram.org":
            assert request.url.path.endswith("/getMe")
            return httpx.Response(200, json={"ok": True, "result": {"id": 123, "is_bot": True, "username": "example"}})
        assert request.headers["Authorization"] == "Bearer managed-secret"
        return httpx.Response(200, json={"data": {"accepted": True}})

    client = ManagedRuntimeClient(config(tmp_path), client=httpx.AsyncClient(transport=httpx.MockTransport(handle)))
    await client.initialize()
    assert client.bot_id == "123"
    assert len(calls) == 2
    await client.report(ready=True)
    assert b'"ready":true' in calls[-1].content
    await client.close()


async def test_claim_rejection_prevents_starting_managed_transport(tmp_path):
    def handle(request):
        if request.url.host == "api.telegram.org":
            return httpx.Response(200, json={"ok": True, "result": {"id": 123, "is_bot": True}})
        return httpx.Response(409, json={"data": {"accepted": False}})

    client = ManagedRuntimeClient(config(tmp_path), client=httpx.AsyncClient(transport=httpx.MockTransport(handle)))
    with pytest.raises(ManagedRuntimeError, match="managed_runtime_rejected"):
        await client.initialize()
    await client.close()
