"""Application orchestration and pairing lifecycle."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from app.config import Config
from app.domain import READ_ONLY_OPERATION_TYPES
from app.event_delivery import EventDeliveryDispatcher, EventDeliveryMetrics
from app.logging import register_secrets
from app.managed import ManagedRuntimeClient, ManagedRuntimeError
from app.sprotect import (
    PermanentBootstrapError,
    SprotectBootstrapClient,
    SprotectPlatformEventsClient,
    TokenAlreadyIssuedError,
    TransientBootstrapError,
    CommandAuthenticationError,
    CommandTransportError,
    PlatformCommandsWebSocketClient,
    is_authentication_close,
    PermanentResultDeliveryError,
    SprotectPlatformResultsClient,
    TransientResultDeliveryError,
)
from app.storage import AdapterIdentity, NewPlatformEvent, PendingResult, PlatformOperation, SQLiteStorage
from app.telegram import (
    PermanentTelegramError,
    TelegramBotClient,
    TelegramPollingConflictError,
    TransientTelegramError,
    TelegramOperationError,
    TelegramOperationsClient,
)
from app.telegram.client import MAX_UPDATES_PER_REQUEST
from app.telegram.partitioning import UNROUTED_PARTITION, migration_target_partition, partition_key_for_update
from websockets.exceptions import ConnectionClosed


class Application:
    """Owns durable identity and the background bootstrap pairing task."""

    def __init__(
        self,
        config: Config,
        *,
        bootstrap_client: SprotectBootstrapClient | None = None,
        telegram_client: TelegramBotClient | None = None,
        platform_events_client: SprotectPlatformEventsClient | None = None,
        platform_commands_client: PlatformCommandsWebSocketClient | None = None,
        telegram_operations_client: TelegramOperationsClient | None = None,
        platform_results_client: SprotectPlatformResultsClient | None = None,
        initial_retry_delay: float = 2.0,
        max_retry_delay: float = 60.0,
        clock: Callable[[], float] = time.time,
        event_dispatch_interval: float = 0.5,
        event_maintenance_interval: float = 60.0,
        event_stats_interval: float = 60.0,
    ) -> None:
        self.config = config
        self.storage = SQLiteStorage(config.database_path)
        self._client = bootstrap_client or SprotectBootstrapClient(config.server_api)
        self._telegram_client = telegram_client
        self._platform_events_client = platform_events_client
        self._platform_commands_client = platform_commands_client
        self._telegram_operations_client = telegram_operations_client
        self._platform_results_client = platform_results_client
        self._initial_retry_delay = initial_retry_delay
        self._max_retry_delay = max_retry_delay
        self._clock = clock
        self._event_dispatch_interval = event_dispatch_interval
        self._event_maintenance_interval = event_maintenance_interval
        self._event_stats_interval = event_stats_interval
        self._event_metrics = EventDeliveryMetrics()
        self._event_dispatcher: EventDeliveryDispatcher | None = None
        self._pairing_task: asyncio.Task[None] | None = None
        self._polling_task: asyncio.Task[None] | None = None
        self._event_delivery_task: asyncio.Task[None] | None = None
        self._commands_task: asyncio.Task[None] | None = None
        self._executor_task: asyncio.Task[None] | None = None
        self._result_delivery_task: asyncio.Task[None] | None = None
        self._transport_states = {
            "bootstrap_ready": False,
            "telegram_polling_ready": False,
            "platform_events_ready": False,
            "platform_commands_ready": False,
        }
        self._started = False
        self._media_task = None
        self._managed_task: asyncio.Task[None] | None = None
        self._managed_client: ManagedRuntimeClient | None = None
        self._telegram_error_code = ""
        self._logger = logging.getLogger(__name__)

    async def start(self) -> None:
        await self.storage.initialize()
        recovered_count = await self.storage.recover_executing_read_only_operations()
        if recovered_count:
            self._logger.warning(
                "platform_read_only_operations_recovered count=%s", recovered_count
            )
        unknown_count = await self.storage.mark_executing_operations_unknown()
        if unknown_count:
            self._logger.error(
                "platform_operation_execution_unknown count=%s; automatic Telegram replay is disabled", unknown_count
            )
        if self.config.managed_adapter_id:
            identity = await self.storage.initialize_managed_identity(self.config.managed_adapter_id, self.config.managed_adapter_token)
            created = False
        else:
            identity, created = await self.storage.get_or_create_identity()
        self._started = True
        self._logger.info("adapter started", extra=self.config.safe_details())
        if created:
            # This is the intentional, one-time user hand-off for bootstrap.
            # Register the secret for redaction immediately afterwards.
            self._logger.warning("Adapter registration key: %s", identity.pairing_secret)
            self._logger.warning("Open Guardian and connect this adapter.")
        register_secrets((identity.pairing_secret, identity.adapter_token, self.config.bot_token))

        if self.config.managed_adapter_id:
            self._managed_client = ManagedRuntimeClient(self.config)
            self._managed_task = asyncio.create_task(self._run_managed(identity), name="managed-runtime")
            return

        if identity.adapter_token:
            await self.storage.update_pairing_status("active")
            self._log_ready(identity)
            self._start_polling(identity)
            self._start_commands(identity)
            self._start_execution(identity)
            return
        if identity.pairing_status == "token_unrecoverable":
            self._logger.error(
                "adapter token cannot be recovered; restore the original /data volume or re-authorize this installation"
            )
            return
        self._pairing_task = asyncio.create_task(self._pairing_loop(), name="bootstrap-pairing")

    async def stop(self) -> None:
        if not self._started:
            return
        for task_name in (
            "_managed_task",
            "_media_task",
            "_result_delivery_task",
            "_executor_task",
            "_commands_task",
            "_polling_task",
            "_event_delivery_task",
            "_pairing_task",
        ):
            task = getattr(self, task_name)
            if task is None:
                continue
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            setattr(self, task_name, None)
        if self._telegram_client is not None:
            await self._telegram_client.close()
        if self._platform_events_client is not None:
            await self._platform_events_client.close()
        if self._telegram_operations_client is not None:
            await self._telegram_operations_client.close()
        if self._platform_results_client is not None:
            await self._platform_results_client.close()
        await self._client.close()
        if self._managed_client is not None:
            await self._managed_client.close()
        await self.storage.close()
        self._started = False
        self._logger.info("adapter stopped")

    async def _run_managed(self, identity: AdapterIdentity) -> None:
        while True:
            try:
                await self._managed_client.initialize()
                break
            except ManagedRuntimeError as error:
                if str(error) in {"telegram_token_invalid", "telegram_unavailable"}:
                    try:
                        await self._managed_client.report(error_code=str(error))
                    except ManagedRuntimeError:
                        pass
                self._logger.warning("managed adapter awaiting initialization: %s", str(error))
                await asyncio.sleep(self._max_retry_delay)
        self._log_ready(identity)
        self._start_polling(identity)
        self._start_commands(identity)
        self._start_execution(identity)
        was_ready = False
        while True:
            try:
                ready = self._transport_states["telegram_polling_ready"] and self._transport_states["platform_commands_ready"]
                error_code = self._telegram_error_code or ("transport_unavailable" if was_ready and not ready else "")
                await self._managed_client.report(ready=ready, error_code=error_code)
                was_ready = was_ready or ready
            except ManagedRuntimeError as error:
                self._logger.warning("managed runtime report failed: %s", str(error))
            await asyncio.sleep(30)

    async def _pairing_loop(self) -> None:
        delay = self._initial_retry_delay
        while True:
            identity, _ = await self.storage.get_or_create_identity()
            try:
                state = await self._client.register_adapter(identity.adapter_id, identity.pairing_secret)
                # Register responses describe current state, but status remains the source of truth.
                state = await self._client.get_pairing_status(identity.adapter_id, identity.pairing_secret)
                identity = await self.storage.update_pairing_status(state.status)
                if state.is_terminal_invalid:
                    self._logger.error("adapter pairing is %s; waiting for backend state change", state.status)
                    await asyncio.sleep(self._max_retry_delay)
                    continue
                if not state.is_active:
                    self._logger.info("adapter awaiting Guardian pairing adapter_id=%s", identity.adapter_id)
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, self._max_retry_delay)
                    continue

                token = await self._client.obtain_token(identity.adapter_id, identity.pairing_secret)
                identity = await self.storage.activate_identity(token)
                self._log_ready(identity)
                self._start_polling(identity)
                self._start_commands(identity)
                self._start_execution(identity)
                return
            except TokenAlreadyIssuedError:
                await self.storage.update_pairing_status("token_unrecoverable")
                self._logger.error(
                    "adapter token was already issued but is absent locally; it cannot be recovered"
                )
                return
            except TransientBootstrapError as error:
                self._logger.warning("Sprotect bootstrap temporarily unavailable; retrying in %.0fs: %s", delay, error)
            except PermanentBootstrapError as error:
                self._logger.error("Sprotect bootstrap rejected adapter registration: %s", error)
            await asyncio.sleep(delay)
            delay = min(delay * 2, self._max_retry_delay)

    def _log_ready(self, identity: AdapterIdentity) -> None:
        self._logger.info("adapter ready platform=telegram adapter_id=%s", identity.adapter_id)
        self._set_transport_state("bootstrap_ready", True)

    @property
    def readiness(self) -> dict[str, bool]:
        """Safe operational snapshot; no secrets or payloads."""
        return dict(self._transport_states)

    @property
    def event_metrics(self) -> dict[str, float | int | bool]:
        """Low-cardinality inbound delivery metrics, safe to export without labels."""
        return self._event_metrics.snapshot()

    def _set_transport_state(self, name: str, value: bool) -> None:
        if self._transport_states[name] == value:
            return
        self._transport_states[name] = value
        self._logger.info(
            "adapter_transport_state bootstrap_ready=%s telegram_polling_ready=%s "
            "platform_events_ready=%s platform_commands_ready=%s",
            self._transport_states["bootstrap_ready"],
            self._transport_states["telegram_polling_ready"],
            self._transport_states["platform_events_ready"],
            self._transport_states["platform_commands_ready"],
        )

    def _start_polling(self, identity: AdapterIdentity) -> None:
        if self._polling_task is not None or identity.adapter_token is None:
            return
        self._telegram_client = self._telegram_client or TelegramBotClient(self.config.bot_token)
        self._platform_events_client = self._platform_events_client or SprotectPlatformEventsClient(
            self.config.server_api,
            identity.adapter_token,
            max_connections=self.config.event_delivery_concurrency,
        )
        self._event_dispatcher = EventDeliveryDispatcher(
            self.storage,
            self._platform_events_client,
            self._event_metrics,
            concurrency=self.config.event_delivery_concurrency,
            max_attempts=self.config.event_max_attempts,
            pending_ttl_seconds=self.config.event_pending_ttl_seconds,
            retention_seconds=self.config.event_retention_seconds,
            initial_retry_delay=self._initial_retry_delay,
            max_retry_delay=self._max_retry_delay,
            dispatch_interval=self._event_dispatch_interval,
            maintenance_interval=self._event_maintenance_interval,
            stats_interval=self._event_stats_interval,
            clock=self._clock,
            on_ready_change=lambda ready: self._set_transport_state("platform_events_ready", ready),
        )
        self._event_delivery_task = asyncio.create_task(
            self._event_dispatcher.run(), name="platform-event-delivery"
        )
        self._polling_task = asyncio.create_task(self._polling_loop(identity.adapter_id), name="telegram-polling")

    def _start_commands(self, identity: AdapterIdentity) -> None:
        if self._commands_task is not None or identity.adapter_token is None:
            return
        self._platform_commands_client = self._platform_commands_client or PlatformCommandsWebSocketClient(
            self.config.server_api, identity.adapter_token
        )
        self._commands_task = asyncio.create_task(
            self._commands_loop(identity.adapter_id), name="platform-command-websocket"
        )

    def _start_execution(self, identity: AdapterIdentity) -> None:
        if identity.adapter_token is None:
            return
        self._telegram_operations_client = self._telegram_operations_client or TelegramOperationsClient(
            self.config.bot_token
        )
        self._platform_results_client = self._platform_results_client or SprotectPlatformResultsClient(
            self.config.server_api, identity.adapter_token
        )
        if self._executor_task is None:
            self._executor_task = asyncio.create_task(self._executor_loop(), name="platform-operation-executor")
        if self._result_delivery_task is None:
            self._result_delivery_task = asyncio.create_task(
                self._result_delivery_loop(), name="platform-result-delivery"
            )
        if self._media_task is None:
            from app.media_transfers import MediaTransfers

            self._media_task = asyncio.create_task(MediaTransfers(self, identity).run(), name="media-transfers")

    async def _polling_loop(self, adapter_id: str) -> None:
        """Ingest Telegram updates into the durable outbox; delivery runs separately.

        The Telegram offset advances only in the same SQLite commit as the whole batch,
        so it means "stored locally", never "delivered to Guardian".
        """
        assert self._telegram_client is not None
        delay = self._initial_retry_delay
        self._logger.info("telegram_polling_started adapter_id=%s", adapter_id)
        while True:
            pending = await self.storage.count_pending_platform_events()
            capacity = self.config.event_max_pending - pending
            if capacity <= 0:
                self._set_backpressure(True, pending)
                await asyncio.sleep(self._event_dispatch_interval)
                continue
            self._set_backpressure(False, pending)
            offset = await self.storage.get_telegram_offset()
            try:
                updates = await self._telegram_client.get_updates(
                    offset, limit=min(capacity, MAX_UPDATES_PER_REQUEST)
                )
            except TelegramPollingConflictError:
                self._telegram_error_code = "telegram_polling_conflict"
                self._set_transport_state("telegram_polling_ready", False)
                self._logger.error("telegram_polling_conflict another Telegram polling instance is active")
                await asyncio.sleep(self._max_retry_delay)
                continue
            except TransientTelegramError as error:
                self._telegram_error_code = "telegram_unavailable"
                self._set_transport_state("telegram_polling_ready", False)
                self._logger.warning("telegram polling temporary failure; retrying in %.0fs: %s", delay, error)
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._max_retry_delay)
                continue
            except PermanentTelegramError as error:
                self._telegram_error_code = "telegram_token_invalid"
                self._set_transport_state("telegram_polling_ready", False)
                self._logger.error("telegram polling degraded: %s", error)
                await asyncio.sleep(self._max_retry_delay)
                continue

            self._telegram_error_code = ""
            self._set_transport_state("telegram_polling_ready", True)
            try:
                progressed = await self._ingest_updates(updates, offset)
            except Exception:
                # Nothing was committed: the offset is unchanged and Telegram resends the batch.
                self._logger.exception("telegram_updates_store_failed retry_in=%.0fs", delay)
                progressed = False
            if not progressed:
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._max_retry_delay)
                continue
            delay = self._initial_retry_delay

    async def _ingest_updates(self, updates: list[dict[str, Any]], offset: int | None) -> bool:
        """Atomically store a batch; False only when it held nothing storable."""
        received_at = self._clock()
        occurred_at = _occurred_at()
        events: list[NewPlatformEvent] = []
        malformed = 0
        for update in updates:
            update_id = update.get("update_id")
            if type(update_id) is not int:
                malformed += 1
                self._logger.error("telegram polling received malformed update without integer update_id")
                continue
            if offset is not None and update_id < offset:
                continue
            event_id = f"telegram:{update_id}"
            partition_key = partition_key_for_update(update)
            if partition_key == UNROUTED_PARTITION:
                self._logger.info(
                    "telegram_update_unrouted telegram_update_id=%s event_id=%s; forwarded without chat partition",
                    update_id,
                    event_id,
                )
            events.append(
                NewPlatformEvent(
                    event_id=event_id,
                    telegram_update_id=update_id,
                    partition_key=partition_key,
                    migrate_to_partition=migration_target_partition(update),
                    envelope={
                        "schema_version": 1,
                        "event_id": event_id,
                        "platform": "telegram",
                        "event_type": "update",
                        "occurred_at": occurred_at,
                        "payload": update,
                    },
                    received_at=received_at,
                )
            )
        if not events:
            return malformed == 0
        next_offset = max(event.telegram_update_id for event in events) + 1
        inserted = await self.storage.store_telegram_updates(events, next_offset)
        for event in events:
            self._logger.debug(
                "telegram_update_received telegram_update_id=%s event_id=%s partition_key=%s",
                event.telegram_update_id,
                event.event_id,
                event.partition_key,
            )
        self._logger.info(
            "telegram_updates_ingested count=%s new=%s next_offset=%s", len(events), inserted, next_offset
        )
        if self._event_dispatcher is not None:
            self._event_dispatcher.wake()
        return True

    def _set_backpressure(self, active: bool, pending: int) -> None:
        if self._event_metrics.backpressure_active == active:
            return
        self._event_metrics.backpressure_active = active
        if active:
            self._event_metrics.backpressure_activations_total += 1
            self._logger.warning(
                "telegram_polling_backpressure active=true pending_events=%s max_pending=%s",
                pending,
                self.config.event_max_pending,
            )
        else:
            self._logger.info(
                "telegram_polling_backpressure active=false pending_events=%s max_pending=%s",
                pending,
                self.config.event_max_pending,
            )

    async def _commands_loop(self, adapter_id: str) -> None:
        assert self._platform_commands_client is not None
        delay = self._initial_retry_delay
        while True:
            connection = None
            try:
                connection = await self._platform_commands_client.connect()
                self._logger.info("platform_commands_connected adapter_id=%s", adapter_id)
                self._set_transport_state("platform_commands_ready", True)
                delay = self._initial_retry_delay
                while True:
                    await self._handle_command_frame(connection, await connection.recv())
            except CommandAuthenticationError as error:
                self._set_transport_state("platform_commands_ready", False)
                self._logger.error("platform commands authentication degraded: %s", error)
                await asyncio.sleep(self._max_retry_delay)
            except ConnectionClosed as error:
                self._set_transport_state("platform_commands_ready", False)
                if is_authentication_close(error):
                    self._logger.error("platform commands authentication degraded: WebSocket closed with 4401")
                    await asyncio.sleep(self._max_retry_delay)
                else:
                    self._logger.warning("platform commands disconnected; retrying in %.0fs", delay)
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, self._max_retry_delay)
            except CommandTransportError as error:
                self._set_transport_state("platform_commands_ready", False)
                self._logger.warning(
                    "platform_command_websocket_handshake_failed url=%s http_status=%s retry_in_seconds=%.0f",
                    error.url or "unavailable",
                    error.http_status if error.http_status is not None else "unavailable",
                    delay,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._max_retry_delay)
            finally:
                if connection is not None:
                    try:
                        await connection.close()
                    except Exception:  # Connection teardown cannot compromise other adapter loops.
                        pass

    async def _handle_command_frame(self, connection: Any, raw_frame: str | bytes) -> None:
        try:
            frame = json.loads(raw_frame)
            if not isinstance(frame, dict) or frame.get("schema_version") != 1:
                raise ValueError("invalid frame")
            frame_type = frame.get("type")
            if frame_type == "heartbeat":
                await connection.send(json.dumps({"type": "heartbeat_ack", "schema_version": 1}))
                return
            if frame_type == "ack_confirmed":
                return
            if frame_type == "error":
                self._logger.warning("platform command gateway returned an error frame")
                return
            if frame_type != "operation":
                raise ValueError("unsupported frame type")
            operation = _parse_operation(frame)
        except (ValueError, TypeError, json.JSONDecodeError):
            self._logger.error("platform_operation_invalid")
            return

        outcome = await self.storage.store_platform_operation(operation)
        if outcome == "conflict":
            self._logger.error("platform_operation_protocol_violation operation_id=%s", operation.operation_id)
            return
        # SQLite commit in store_platform_operation completes before this ACK is written.
        await connection.send(
            json.dumps({"type": "ack", "schema_version": 1, "operation_id": operation.operation_id})
        )
        if outcome == "new":
            self._logger.info(
                "platform_operation_received operation_id=%s operation_type=%s",
                operation.operation_id,
                operation.operation_type,
            )
        else:
            self._logger.info("platform_operation_duplicate operation_id=%s", operation.operation_id)

    async def _executor_loop(self) -> None:
        assert self._telegram_operations_client is not None
        delay = self._initial_retry_delay
        while True:
            operation = await self.storage.claim_next_platform_operation()
            if operation is None:
                await asyncio.sleep(0.2)
                continue
            self._logger.info(
                "platform_operation_executing operation_id=%s operation_type=%s attempt=%s",
                operation.operation_id,
                operation.operation_type,
                operation.attempt_count,
            )
            try:
                result_payload = await self._execute_operation(operation)
            except TelegramOperationError as error:
                if operation.operation_type in READ_ONLY_OPERATION_TYPES and (
                    error.retryable or error.ambiguous
                ):
                    await self.storage.requeue_platform_operation(operation.operation_id)
                    self._logger.warning(
                        "platform_operation_retry operation_id=%s retry_in=%.0fs code=%s",
                        operation.operation_id,
                        delay,
                        error.code,
                    )
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, self._max_retry_delay)
                    continue
                if error.retryable and operation.attempt_count < 5:
                    await self.storage.requeue_platform_operation(operation.operation_id)
                    self._logger.warning(
                        "platform_operation_retry operation_id=%s retry_in=%.0fs code=%s",
                        operation.operation_id,
                        delay,
                        error.code,
                    )
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, self._max_retry_delay)
                    continue
                if error.ambiguous:
                    await self.storage.mark_executing_operations_unknown()
                    self._logger.error(
                        "platform_operation_execution_unknown operation_id=%s code=%s",
                        operation.operation_id,
                        error.code,
                    )
                    delay = self._initial_retry_delay
                    continue
                await self._complete_with_result(
                    operation,
                    status="failed",
                    result=error.terminal_result or {},
                    error={
                        "code": error.code,
                        "description": error.description,
                        "retryable": error.retryable,
                    },
                )
            except Exception:
                # An unexpected local failure has unknown action state, so never replay it automatically.
                await self.storage.mark_executing_operations_unknown()
                self._logger.exception("platform_operation_execution_unknown operation_id=%s", operation.operation_id)
            else:
                await self._complete_with_result(operation, status="succeeded", result=result_payload, error=None)
            delay = self._initial_retry_delay

    async def _execute_operation(self, operation: PlatformOperation) -> dict[str, object]:
        assert self._telegram_operations_client is not None
        if operation.operation_type == "send_message":
            return await self._telegram_operations_client.send_message(operation.payload)
        if operation.operation_type == "delete_message":
            return await self._telegram_operations_client.delete_message(operation.payload)
        if operation.operation_type == "get_chat_member":
            return await self._telegram_operations_client.get_chat_member(operation.payload)
        if operation.operation_type == "get_user_info":
            return await self._telegram_operations_client.get_user_info(operation.payload)
        if operation.operation_type == "get_resource_administrators":
            return await self._telegram_operations_client.get_resource_administrators(operation.payload)
        if operation.operation_type == "get_resource_member_count":
            return await self._telegram_operations_client.get_resource_member_count(operation.payload)
        if operation.operation_type == "get_resource_info":
            return await self._telegram_operations_client.get_resource_info(operation.payload)
        if operation.operation_type == "get_resource_bot_membership":
            return await self._telegram_operations_client.get_resource_bot_membership(operation.payload)
        raise TelegramOperationError("unsupported_operation")

    async def _complete_with_result(
        self,
        operation: PlatformOperation,
        *,
        status: str,
        result: dict[str, object],
        error: dict[str, object] | None,
    ) -> None:
        pending_result = PendingResult(
            result_id=str(uuid.uuid4()),
            operation_id=operation.operation_id,
            schema_version=1,
            platform="telegram",
            status=status,
            result=result,
            error=error,
            completed_at=_occurred_at(),
            delivery_status="pending",
        )
        await self.storage.complete_operation_with_result(pending_result)
        self._logger.info(
            "platform_operation_completed operation_id=%s result_id=%s status=%s",
            operation.operation_id,
            pending_result.result_id,
            status,
        )

    async def _result_delivery_loop(self) -> None:
        assert self._platform_results_client is not None
        delay = self._initial_retry_delay
        while True:
            pending_results = await self.storage.list_pending_results()
            if not pending_results:
                await asyncio.sleep(0.2)
                continue
            for pending_result in pending_results:
                try:
                    outcome = await self._platform_results_client.deliver(pending_result)
                except TransientResultDeliveryError as error:
                    self._logger.warning(
                        "platform_result_retry result_id=%s retry_in=%.0fs: %s",
                        pending_result.result_id,
                        delay,
                        error,
                    )
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, self._max_retry_delay)
                    break
                except PermanentResultDeliveryError as error:
                    self._logger.error(
                        "platform_result_delivery_degraded result_id=%s: %s", pending_result.result_id, error
                    )
                    await asyncio.sleep(self._max_retry_delay)
                    break
                await self.storage.mark_result_delivered(pending_result.result_id)
                delay = self._initial_retry_delay
                self._logger.info("platform_result_delivered result_id=%s outcome=%s", pending_result.result_id, outcome)


def _occurred_at() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _parse_operation(frame: dict[str, Any]) -> PlatformOperation:
    raw_operation = frame.get("operation")
    if not isinstance(raw_operation, dict):
        raise ValueError("operation is missing")
    operation_id = raw_operation.get("operation_id")
    schema_version = raw_operation.get("schema_version")
    platform = raw_operation.get("platform")
    operation_type = raw_operation.get("operation_type")
    payload = raw_operation.get("payload")
    if (
        not isinstance(operation_id, str)
        or type(schema_version) is not int
        or schema_version != 1
        or platform != "telegram"
        or not isinstance(operation_type, str)
        or not operation_type
        or not isinstance(payload, dict)
    ):
        raise ValueError("invalid operation")
    try:
        uuid.UUID(operation_id)
    except ValueError as error:
        raise ValueError("invalid operation id") from error
    return PlatformOperation(
        operation_id=operation_id,
        schema_version=schema_version,
        platform=platform,
        operation_type=operation_type,
        payload=payload,
        status="received",
        received_at=datetime.now(UTC).isoformat(),
    )
