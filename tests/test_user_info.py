import json

import httpx
import pytest

from app.domain.operations import READ_ONLY_OPERATION_TYPES
from app.telegram import TelegramOperationError, TelegramOperationsClient


@pytest.mark.asyncio
async def test_user_info_gets_only_public_fields_from_private_chat():
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "ok": True,
                "result": {
                    "id": 700,
                    "type": "private",
                    "first_name": "New",
                    "last_name": "Name",
                    "username": "renamed",
                    "bio": "private extra",
                    "birthdate": {"day": 1},
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        result = await TelegramOperationsClient("bot-token", client).get_user_info(
            {"user": {"id": "700"}}
        )
    assert str(requests[0].url).endswith("/getChat")
    assert json.loads(requests[0].content) == {"chat_id": "700"}
    assert result["user"] == {
        "id": "700",
        "first_name": "New",
        "last_name": "Name",
        "username": "renamed",
    }
    assert set(result) == {"user", "observed_at"}
    assert "get_user_info" in READ_ONLY_OPERATION_TYPES


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "profile",
    [
        {"id": 701, "type": "private", "first_name": "Wrong"},
        {"id": 700, "type": "supergroup", "title": "Wrong"},
        {"id": True, "type": "private", "first_name": "Wrong"},
        {"id": 700, "type": "private", "first_name": 12},
    ],
)
async def test_user_info_rejects_mismatched_or_invalid_snapshot(profile):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json={"ok": True, "result": profile})
        )
    ) as client:
        with pytest.raises(TelegramOperationError, match="telegram_invalid_response"):
            await TelegramOperationsClient("bot-token", client).get_user_info(
                {"user": {"id": "700"}}
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("user_id", [700, "-100", "", "0", "abc", "9" * 255])
async def test_user_info_rejects_invalid_id_without_remote_call(user_id):
    calls = []
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: calls.append(request) or httpx.Response(500)
        )
    ) as client:
        with pytest.raises(TelegramOperationError, match="invalid_operation_payload"):
            await TelegramOperationsClient("bot-token", client).get_user_info(
                {"user": {"id": user_id}}
            )
    assert calls == []


@pytest.mark.asyncio
async def test_user_info_clears_missing_username():
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _: httpx.Response(
                200,
                json={
                    "ok": True,
                    "result": {"id": 700, "type": "private", "first_name": "Name"},
                },
            )
        )
    ) as client:
        result = await TelegramOperationsClient("bot-token", client).get_user_info(
            {"user": {"id": "700"}}
        )
    assert result["user"]["username"] is None
    assert result["user"]["last_name"] is None
