"""Bounded media workers. URLs and downloaded bytes are never persisted or logged."""

import asyncio
import hashlib
import logging
import time
from urllib.parse import urlsplit

import httpx

from app.sprotect.urls import http_endpoint
from app.telegram.operations import TelegramOperationError


class TransferError(Exception):
    def __init__(self, code, *, permanent=False):
        self.code, self.permanent = code, permanent
        super().__init__(code)


class MediaTransfers:
    def __init__(self, application, identity, *, client=None):
        self.app, self.config, self.identity = application, application.config, identity
        self.client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(30, connect=10),
            follow_redirects=False,
            limits=httpx.Limits(
                max_connections=self.config.file_transfer_concurrency * 2
            ),
        )
        self._owns_client = client is None
        self.base = http_endpoint(
            self.config.server_api, "/api/v1/platform-adapters/files/"
        )
        self.telegram = f"https://api.telegram.org/bot{self.config.bot_token}"

    async def api(self, path, body=None):
        response = await self.client.post(
            self.base + path,
            json=body or {},
            headers={"Authorization": f"Bearer {self.identity.adapter_token}"},
        )
        if response.status_code in (401, 403):
            raise TransferError("adapter_authentication_unavailable")
        if response.status_code >= 500 or response.status_code in (408, 429):
            raise TransferError("backend_unavailable")
        if response.status_code >= 400:
            raise TransferError("attachment_source_unavailable", permanent=True)
        return response.json()["data"]

    async def read_bounded(self, url, limit):
        if urlsplit(url).scheme != "https":
            raise TransferError("file_transfer_invalid", permanent=True)
        chunks, size = [], 0
        async with self.client.stream("GET", url) as response:
            if response.status_code >= 400:
                raise TransferError("file_download_unavailable")
            declared = response.headers.get("content-length")
            if declared and declared.isdigit() and int(declared) > limit:
                raise TransferError("file_too_large", permanent=True)
            async for chunk in response.aiter_bytes(chunk_size=65536):
                size += len(chunk)
                if size > limit:
                    raise TransferError("file_too_large", permanent=True)
                chunks.append(chunk)
        if not size:
            raise TransferError("file_transfer_invalid", permanent=True)
        return b"".join(chunks)

    async def inbound(self, job):
        part = job["payload"]
        path = f"inbound/{part['update_id']}/{part['key']}/"
        if part.get("terminal_error"):
            await self.api(path + "failure/", {"error_code": part["terminal_error"]})
            return
        resolved = await self.api(path + "resolve/")
        if resolved["attachment"]["status"] == "ready":
            return
        limit = min(self.config.files_max_bytes, resolved["max_bytes"])
        if (part.get("declared_size") or 0) > limit:
            raise TransferError("file_too_large", permanent=True)
        response = await self.client.post(
            self.telegram + "/getFile", json={"file_id": part["platform_file_id"]}
        )
        if response.status_code == 429 or response.status_code >= 500:
            raise TransferError("telegram_unavailable")
        body = response.json()
        if not response.is_success or not body.get("ok"):
            raise TransferError("telegram_file_unavailable", permanent=True)
        result = body["result"]
        if (result.get("file_size") or 0) > limit:
            raise TransferError("file_too_large", permanent=True)
        file_path = result.get("file_path", "")
        if (
            not isinstance(file_path, str)
            or not file_path
            or file_path.startswith("/")
            or ".." in file_path.split("/")
            or "?" in file_path
            or "#" in file_path
            or "\\" in file_path
        ):
            raise TransferError("file_transfer_invalid", permanent=True)
        data = await self.read_bounded(
            f"https://api.telegram.org/file/bot{self.config.bot_token}/{file_path}",
            limit,
        )
        started = await self.api(
            path + "start/",
            {"size": len(data), "sha256": hashlib.sha256(data).hexdigest()},
        )
        if started["attachment"]["status"] == "ready":
            return
        upload = started["upload"]
        if urlsplit(upload["url"]).scheme != "https":
            raise TransferError("file_transfer_invalid", permanent=True)
        response = await self.client.post(
            upload["url"],
            data=upload["fields"],
            files={"file": ("file", data, "application/octet-stream")},
        )
        if not response.is_success:
            raise TransferError("file_upload_unavailable")
        completed = await self.api(
            path + "complete/", {"file_id": started["attachment"]["file_id"]}
        )
        if completed["attachment"]["status"] != "ready":
            raise TransferError("file_transfer_invalid", permanent=True)

    async def outbound(self, job):
        operation = await self.app.storage.get_platform_operation(job["source_id"])
        if operation is None or operation.status != "received":
            return
        file = (await self.api(f"deliveries/{operation.operation_id}/download/"))[
            "file"
        ]
        if file["size"] > self.config.files_max_bytes:
            raise TransferError("file_too_large", permanent=True)
        data = await self.read_bounded(
            file["url"], min(file["size"], self.config.files_max_bytes)
        )
        if (
            len(data) != file["size"]
            or hashlib.sha256(data).hexdigest() != file["sha256"]
        ):
            raise TransferError("file_transfer_invalid", permanent=True)
        if not await self.app.storage.begin_file_send(operation.operation_id):
            return
        try:
            result = await self.app._telegram_operations_client.send_file(
                operation.payload, file, data
            )
        except TelegramOperationError as error:
            if error.ambiguous:
                await self.app.storage.mark_file_send_unknown(operation.operation_id)
                await self.report_unknown(job)
                return "unknown"
            if error.retryable:
                await self.app.storage.requeue_platform_operation(
                    operation.operation_id
                )
                raise TransferError("telegram_unavailable") from None
            await self.app._complete_with_result(
                operation,
                status="failed",
                result={},
                error={
                    "code": error.code,
                    "description": "File send failed",
                    "retryable": False,
                },
            )
        else:
            await self.app._complete_with_result(
                operation, status="succeeded", result=result, error=None
            )

    async def report_unknown(self, job):
        try:
            await self.api(f"deliveries/{job['source_id']}/unknown/")
        except (TransferError, httpx.HTTPError, ValueError, TimeoutError):
            await self.app.storage.finish_media(
                job["id"],
                "pending",
                time.time(),
                "execution_unknown",
                retry_at=time.time() + 60,
            )
        else:
            await self.app.storage.finish_media(
                job["id"], "unknown", time.time(), "execution_unknown"
            )

    async def run_one(self, job):
        if job["direction"] == "outbound":
            operation = await self.app.storage.get_platform_operation(job["source_id"])
            if operation and operation.status == "execution_unknown":
                await self.report_unknown(job)
                return
        try:
            if (
                not job["payload"].get("terminal_error")
                and time.time() - job["created_at"]
                > self.config.file_transfer_ttl_seconds
            ):
                raise TransferError("file_transfer_expired", permanent=True)
            async with asyncio.timeout(self.config.file_transfer_timeout_seconds):
                if job["direction"] == "inbound":
                    await self.inbound(job)
                elif await self.outbound(job) == "unknown":
                    return
        except (
            TransferError,
            httpx.HTTPError,
            TimeoutError,
            ValueError,
            KeyError,
            TypeError,
        ) as error:
            if job["direction"] == "outbound":
                operation = await self.app.storage.get_platform_operation(
                    job["source_id"]
                )
                if operation and operation.status in ("executing", "execution_unknown"):
                    await self.app.storage.mark_file_send_unknown(
                        operation.operation_id
                    )
                    await self.report_unknown(job)
                    return
            code = (
                error.code
                if isinstance(error, TransferError)
                else "file_transfer_invalid"
            )
            terminal = (isinstance(error, TransferError) and error.permanent) or job[
                "attempts"
            ] >= 5
            logging.getLogger(__name__).warning(
                "media_transfer_failure id=%s attempt=%s code=%s terminal=%s",
                job["id"],
                job["attempts"],
                code,
                terminal,
            )
            if terminal:
                if (
                    job["direction"] == "inbound"
                    and code != "attachment_source_unavailable"
                ):
                    part = job["payload"]
                    report = (
                        code
                        if code
                        in {
                            "file_too_large",
                            "telegram_file_unavailable",
                            "file_transfer_expired",
                        }
                        else "file_transfer_exhausted"
                    )
                    try:
                        await self.api(
                            f"inbound/{part['update_id']}/{part['key']}/failure/",
                            {"error_code": report},
                        )
                    except (TransferError, httpx.HTTPError):
                        # Reporting is durable too: retry it without fetching the binary again.
                        job["payload"]["terminal_error"] = report
                        await self.app.storage.defer_media_failure(
                            job["id"], report, time.time() + 60
                        )
                        return
                elif job["direction"] == "outbound":
                    operation = await self.app.storage.get_platform_operation(
                        job["source_id"]
                    )
                    if operation and operation.status == "received":
                        await self.app._complete_with_result(
                            operation,
                            status="failed",
                            result={},
                            error={
                                "code": code,
                                "description": "File transfer failed",
                                "retryable": False,
                            },
                        )
                await self.app.storage.finish_media(
                    job["id"], "failed", time.time(), code
                )
            else:
                await self.app.storage.finish_media(
                    job["id"],
                    "pending",
                    time.time(),
                    code,
                    retry_at=time.time() + min(60, 2 ** job["attempts"]),
                )
            return
        await self.app.storage.finish_media(job["id"], "completed", time.time())

    async def worker(self):
        while True:
            job = await self.app.storage.claim_media(time.time())
            if job is None:
                await asyncio.sleep(0.2)
                continue
            await self.run_one(job)

    async def run(self):
        try:
            async with asyncio.TaskGroup() as group:
                for _ in range(self.config.file_transfer_concurrency):
                    group.create_task(self.worker())
        finally:
            if self._owns_client:
                await self.client.aclose()
