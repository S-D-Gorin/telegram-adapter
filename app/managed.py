"""Optional managed-hosting handshake. Never log response bodies or token URLs."""

import httpx

from app.config import Config
from app.sprotect.urls import http_endpoint


class ManagedRuntimeError(Exception):
    pass


class ManagedRuntimeClient:
    def __init__(self, config: Config, *, client: httpx.AsyncClient | None = None) -> None:
        self.config = config
        self.client = client or httpx.AsyncClient(timeout=15, follow_redirects=False)
        self.bot_id = ""
        self.username = ""

    async def initialize(self) -> None:
        try:
            response = await self.client.post(
                f"https://api.telegram.org/bot{self.config.bot_token}/getMe"
            )
            if response.status_code in {400, 401, 404}:
                await self.report(error_code="telegram_token_invalid")
                raise ManagedRuntimeError("telegram_token_invalid")
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                raise ManagedRuntimeError("telegram_unavailable")
            bot = payload.get("result")
            if (
                not payload.get("ok")
                or not isinstance(bot, dict)
                or bot.get("is_bot") is not True
                or not isinstance(bot.get("id"), int)
            ):
                raise ManagedRuntimeError("telegram_invalid_identity")
            self.bot_id = str(bot["id"])
            self.username = bot.get("username", "")
            # Claim identity before getUpdates; rejects another managed or external adapter.
            await self.report()
        except (httpx.HTTPError, ValueError) as error:
            raise ManagedRuntimeError("telegram_unavailable") from error

    async def report(self, *, ready: bool = False, error_code: str = "") -> None:
        try:
            response = await self.client.post(
                http_endpoint(self.config.server_api, "/api/v1/platform-adapters/managed/runtime/"),
                headers={"Authorization": f"Bearer {self.config.managed_adapter_token}"},
                json={
                    "bot_id": self.bot_id, "username": self.username,
                    "ready": ready, "error_code": error_code,
                },
            )
            if response.status_code >= 400:
                raise ManagedRuntimeError("managed_runtime_rejected")
            payload = response.json()
            if (
                not isinstance(payload, dict)
                or not isinstance(payload.get("data"), dict)
                or payload["data"].get("accepted") is not True
            ):
                raise ManagedRuntimeError("managed_runtime_rejected")
        except (httpx.HTTPError, ValueError) as error:
            raise ManagedRuntimeError("managed_runtime_unavailable") from error

    async def close(self) -> None:
        await self.client.aclose()
