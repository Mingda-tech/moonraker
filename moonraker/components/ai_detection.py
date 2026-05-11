# AI Detection Component for 3D Printer Defect Detection
#
# Copyright (C) 2024
#
# This file may be distributed under the terms of the GNU GPLv3 license.

from __future__ import annotations
import asyncio
import contextlib
import logging
import time
import uuid
from ..common import JobEvent, RequestType

from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Optional,
    Set,
    Tuple,
)

if TYPE_CHECKING:
    from ..confighelper import ConfigHelper
    from ..common import WebRequest
    from .http_client import HttpClient
    from .database import MoonrakerDatabase
    from .klippy_apis import KlippyAPI
    from .job_state import JobState

# Maximum history entries to keep
MAX_HISTORY_SIZE = 100
# Database namespace
DB_NAMESPACE = "ai_detection"
# Internal timeout when waiting for macro-linked detection results
DETECTION_REQUEST_TIMEOUT = 90.0
ERROR_CODE_SERVICE_UNAVAILABLE = "service_unavailable"
FIRST_LAYER_PREPARE_TIMEOUT = 600.0

# Supported defect types
SUPPORTED_DEFECT_TYPES = [
    "spaghetti",
    "coco80",
    "warphead",
    "foreignBody",
    "tooLessAndTooMuch",
    "warpEdgesAndNonStick"
]

PRE_PRINT_ONLY_DEFECT_TYPES = {"foreignBody"}
TIME_SCHEDULE_DISABLED_DEFECT_TYPES = PRE_PRINT_ONLY_DEFECT_TYPES.union({
    "warphead"
})

TRIGGER_SOURCE_API = "api"
TRIGGER_SOURCE_MANUAL = "manual"
TRIGGER_SOURCE_SCHEDULER = "scheduler"
TRIGGER_SOURCE_PRE_PRINT = "pre_print"
TRIGGER_SOURCE_LAYER_CHANGE = "layer_change"
TRIGGER_SOURCE_FIRST_LAYER_SCAN = "first_layer_scan"
FIRST_LAYER_SCAN_DEFECT_TYPE = "tooLessAndTooMuch"


class AIDetection:
    """Moonraker-side AI detection orchestrator for Klipper printers."""

    def __init__(self, config: ConfigHelper) -> None:
        self.server = config.get_server()
        self.name = config.get_name()
        self.event_loop = self.server.get_event_loop()

        # Read configuration with defaults
        self.base_url: str = config.get("base_url", "http://localhost:5000")
        self.enabled: bool = config.getboolean("enabled", True)
        self.pause_on_defect: bool = config.getboolean(
            "pause_on_defect", True
        )

        # Initialize per-category settings with defaults
        self.categories: Dict[str, Dict[str, Any]] = self._default_categories()

        # Get HTTP client component
        self.http_client: HttpClient = self.server.lookup_component(
            "http_client"
        )

        # Internal state
        self.last_detection: Optional[Dict[str, Any]] = None
        self.detection_history: List[Dict[str, Any]] = []
        self._service_available: bool = False
        self._detect_locks: Dict[str, asyncio.Lock] = {
            defect_type: asyncio.Lock()
            for defect_type in SUPPORTED_DEFECT_TYPES
        }
        self._pending_request_futures: Dict[str, asyncio.Future] = {}
        self._scheduler_handles: Dict[str, asyncio.TimerHandle] = {}
        self._scheduler_active: bool = False
        self._print_state: str = "standby"
        self._dispatch_request_id: Optional[str] = None
        self._current_detection: Optional[Dict[str, Any]] = None
        self._first_layer_scan_task: Optional[asyncio.Task] = None
        self._first_layer_scan_stop: Optional[asyncio.Event] = None
        self._first_layer_scan_prepare_futures: Dict[
            str, asyncio.Future
        ] = {}
        self._first_layer_scan_state: Dict[str, Any] = {
            "active": False,
            "phase": "idle",
            "started_at": None,
            "completed_at": None,
            "request_id": None,
            "defect_type": None,
            "trigger_layer": None,
            "current_layer": None,
            "total_segments": 0,
            "current_segment": 0,
            "detections_run": 0,
            "last_detection": None,
            "blocking_detections": [],
            "stop_reason": None,
            "last_error": None,
        }
        self._runtime_state: Dict[str, Dict[str, Any]] = {
            defect_type: {
                "running": False,
                "next_run_at": None,
                "last_run_at": None,
                "last_error": None,
                "pre_print_only": defect_type in PRE_PRINT_ONLY_DEFECT_TYPES,
            }
            for defect_type in SUPPORTED_DEFECT_TYPES
        }

        # Register API endpoints
        self.server.register_endpoint(
            "/server/ai_detection/status",
            RequestType.GET,
            self._handle_status_request
        )
        self.server.register_endpoint(
            "/server/ai_detection/detect",
            RequestType.POST,
            self._handle_detect_request
        )
        self.server.register_endpoint(
            "/server/ai_detection/history",
            RequestType.GET,
            self._handle_history_request
        )
        self.server.register_endpoint(
            "/server/ai_detection/settings",
            RequestType.GET | RequestType.POST,
            self._handle_settings_request
        )
        self.server.register_endpoint(
            "/server/ai_detection/service_status",
            RequestType.GET,
            self._handle_service_status_request
        )
        self.server.register_endpoint(
            "/server/ai_detection/models",
            RequestType.GET,
            self._handle_models_request
        )
        self.server.register_endpoint(
            "/server/ai_detection/video_streams",
            RequestType.GET,
            self._handle_video_streams_request
        )

        # Register remote method for Klipper macro integration.
        # Usage in printer.cfg:
        #   {action_call_remote_method("ai_detect",
        #                              defect_type="warphead")}
        self.server.register_remote_method(
            "ai_detect", self._remote_detect
        )
        self.server.register_remote_method(
            "ai_first_layer_scan_start",
            self._remote_first_layer_scan_start
        )
        self.server.register_remote_method(
            "ai_first_layer_scan_prepared",
            self._remote_first_layer_scan_prepared
        )

        # Register event handlers
        self.server.register_event_handler(
            "server:klippy_ready", self._on_klippy_ready
        )
        self.server.register_event_handler(
            "server:klippy_disconnect", self._on_klippy_disconnect
        )
        self.server.register_event_handler(
            "job_state:state_changed", self._on_job_state_changed
        )

        # Register notifications
        self.server.register_notification(
            "ai_detection:defect_detected"
        )
        self.server.register_notification(
            "ai_detection:detection_complete"
        )
        self.server.register_notification(
            "ai_detection:status_changed"
        )

    def _default_categories(self) -> Dict[str, Dict[str, Any]]:
        """Return default category settings."""
        return {
            "spaghetti": {
                "enabled": True,
                "confidence_threshold": 0.7,
                "detection_interval": 30.0,
                "scheduled": True,
            },
            "warphead": {
                "enabled": True,
                "confidence_threshold": 0.7,
                "detection_interval": 300.0,
                "scheduled": False,
            },
            "tooLessAndTooMuch": {
                "enabled": True,
                "confidence_threshold": 0.7,
                "detection_interval": 60.0,
                "scheduled": False,
                "blocking_classes": ["tooLess", "tooMuch"],
            },
            "warpEdgesAndNonStick": {
                "enabled": True,
                "confidence_threshold": 0.7,
                "detection_interval": 300.0,
                "scheduled": True,
            },
            "foreignBody": {
                "enabled": True,
                "confidence_threshold": 0.7,
                "detection_interval": 99999.0,
                "scheduled": False,
            },
            "coco80": {
                "enabled": False,
                "confidence_threshold": 0.5,
                "detection_interval": 300.0,
                "scheduled": False,
            }
        }

    async def component_init(self) -> None:
        """Async initialization - load settings from database."""
        await self._load_settings_from_db()
        await self._check_service_health()
        if self._is_printing():
            self._restart_scheduler("component_init")
        logging.info(
            f"AI Detection component initialized. "
            f"Service available: {self._service_available}"
        )

    async def _load_settings_from_db(self) -> None:
        """Load user settings from database, overriding config defaults."""
        db: MoonrakerDatabase = self.server.lookup_component("database")
        saved_settings: Dict[str, Any] = await db.get_item(
            DB_NAMESPACE, "settings", default={}
        )
        if saved_settings:
            # Check for old format (migration)
            if "defect_types" in saved_settings:
                # Migrate old format to new
                old_types = saved_settings.get("defect_types", [])
                old_threshold = saved_settings.get("confidence_threshold", 0.7)

                # Create new categories structure
                categories = {}
                for defect_type in SUPPORTED_DEFECT_TYPES:
                    categories[defect_type] = {
                        "enabled": defect_type in old_types,
                        "confidence_threshold": old_threshold
                    }

                self.categories = categories
                self.enabled = saved_settings.get("enabled", self.enabled)
                self.pause_on_defect = saved_settings.get(
                    "pause_on_defect", self.pause_on_defect
                )

                # Save migrated settings
                self._apply_category_defaults(use_default_schedule=True)
                self._normalize_categories()
                await self._save_settings_to_db()
                logging.info("Migrated AI detection settings to new format")
            else:
                # New format
                self.categories = saved_settings.get(
                    "categories", self.categories
                )
                self.enabled = saved_settings.get("enabled", self.enabled)
                self.pause_on_defect = saved_settings.get(
                    "pause_on_defect", self.pause_on_defect
                )
                # Backfill newly added fields without overwriting the user's
                # saved scheduling choices.
                self._apply_category_defaults()
                self._normalize_categories()
                logging.debug(
                    "AI Detection settings loaded from database"
                )

    async def _save_settings_to_db(self) -> None:
        """Save current settings to database."""
        db: MoonrakerDatabase = self.server.lookup_component("database")
        settings = {
            "enabled": self.enabled,
            "categories": self.categories,
            "pause_on_defect": self.pause_on_defect,
        }
        await db.insert_item(DB_NAMESPACE, "settings", settings)
        logging.debug("AI Detection settings saved to database")

    def _normalize_categories(self) -> None:
        """Normalize persisted category state for special scheduling rules."""
        for cat_name, cat_settings in self.categories.items():
            if (
                cat_name in TIME_SCHEDULE_DISABLED_DEFECT_TYPES and
                cat_settings.get("scheduled", False)
            ):
                logging.info(
                    "AI Detection: forcing scheduled=False for %s",
                    cat_name
                )
                cat_settings["scheduled"] = False

    def _apply_category_defaults(
        self, use_default_schedule: bool = False
    ) -> None:
        defaults = self._default_categories()
        for cat_name, cat_settings in self.categories.items():
            default_cat = defaults.get(cat_name, {})
            if "enabled" not in cat_settings:
                cat_settings["enabled"] = default_cat.get("enabled", False)
            if "confidence_threshold" not in cat_settings:
                cat_settings["confidence_threshold"] = default_cat.get(
                    "confidence_threshold", 0.7
                )
            if "detection_interval" not in cat_settings:
                cat_settings["detection_interval"] = default_cat.get(
                    "detection_interval", 300.0
                )
            if use_default_schedule or "scheduled" not in cat_settings:
                cat_settings["scheduled"] = default_cat.get(
                    "scheduled", False
                )
            if (
                "blocking_classes" not in cat_settings and
                "blocking_classes" in default_cat
            ):
                cat_settings["blocking_classes"] = list(
                    default_cat["blocking_classes"]
                )
            if (
                "ignore_classes" not in cat_settings and
                "ignore_classes" in default_cat
            ):
                cat_settings["ignore_classes"] = list(
                    default_cat["ignore_classes"]
                )

    def _generate_request_id(self) -> str:
        return f"ai_{int(time.time() * 1000)}_{uuid.uuid4().hex[:8]}"

    def _normalize_trigger_source(
        self, source: Optional[str], default: str = TRIGGER_SOURCE_MANUAL
    ) -> str:
        normalized = str(source or default).strip().lower()
        return normalized or default

    def _build_runtime_snapshot(self) -> Dict[str, Dict[str, Any]]:
        return {
            defect_type: dict(runtime)
            for defect_type, runtime in self._runtime_state.items()
        }

    def _build_status_payload(
        self,
        service_health: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        payload = {
            "enabled": self.enabled,
            "categories": self.categories,
            "pause_on_defect": self.pause_on_defect,
            "service_available": self._service_available,
            "last_detection": self.last_detection,
            "runtime": {
                "scheduler": {
                    "active": self._scheduler_active,
                    "print_state": self._print_state,
                    "running": self._current_detection is not None,
                    "current_detection": (
                        dict(self._current_detection)
                        if self._current_detection is not None else None
                    ),
                },
                "categories": self._build_runtime_snapshot(),
                "first_layer_scan": dict(self._first_layer_scan_state),
            }
        }
        if service_health is not None:
            payload["service_health"] = service_health
        return payload

    def _send_status_changed(self, reason: str) -> None:
        payload = self._build_status_payload()
        payload["reason"] = reason
        self.server.send_event("ai_detection:status_changed", payload)

    def _set_runtime_state(
        self,
        defect_type: str,
        *,
        running: Optional[bool] = None,
        next_run_at: Any = None,
        last_run_at: Any = None,
        last_error: Any = None
    ) -> None:
        runtime = self._runtime_state.setdefault(defect_type, {
            "running": False,
            "next_run_at": None,
            "last_run_at": None,
            "last_error": None,
            "pre_print_only": defect_type in PRE_PRINT_ONLY_DEFECT_TYPES,
        })
        if running is not None:
            runtime["running"] = running
        if next_run_at is not None:
            runtime["next_run_at"] = next_run_at
        if last_run_at is not None:
            runtime["last_run_at"] = last_run_at
        if last_error is not None:
            runtime["last_error"] = last_error

    def _clear_runtime_field(self, defect_type: str, field: str) -> None:
        runtime = self._runtime_state.setdefault(defect_type, {
            "running": False,
            "next_run_at": None,
            "last_run_at": None,
            "last_error": None,
            "pre_print_only": defect_type in PRE_PRINT_ONLY_DEFECT_TYPES,
        })
        runtime[field] = None

    def _start_current_detection(
        self, defect_type: str, request_id: str, trigger_source: str
    ) -> None:
        self._current_detection = {
            "defect_type": defect_type,
            "request_id": request_id,
            "trigger_source": trigger_source,
            "started_at": time.time(),
        }
        self._set_runtime_state(defect_type, running=True)
        self._clear_runtime_field(defect_type, "last_error")
        self._clear_runtime_field(defect_type, "next_run_at")
        self._send_status_changed("detection_started")

    def _finish_current_detection(
        self,
        defect_type: str,
        request_id: str,
        error: Optional[str] = None
    ) -> None:
        self._set_runtime_state(
            defect_type,
            running=False,
            last_run_at=time.time(),
        )
        if error is None:
            self._clear_runtime_field(defect_type, "last_error")
        else:
            self._set_runtime_state(defect_type, last_error=error)
        if (
            self._current_detection is not None and
            self._current_detection.get("request_id") == request_id
        ):
            self._current_detection = None
        self._send_status_changed("detection_finished")

    def _build_error_result(
        self,
        defect_type: str,
        error: str,
        *,
        request_id: Optional[str] = None,
        trigger_source: str = TRIGGER_SOURCE_API,
        busy: bool = False,
        error_code: Optional[str] = None,
        http_status: Optional[int] = None,
    ) -> Dict[str, Any]:
        result = {
            "success": False,
            "error": error,
            "model_name": defect_type,
            "defect_type": defect_type,
            "request_id": request_id,
            "trigger_source": trigger_source,
            "timestamp": time.time(),
            "has_defect": False,
            "detections": [],
        }
        if busy:
            result["busy"] = True
        if error_code is not None:
            result["error_code"] = error_code
        if http_status is not None:
            result["http_status"] = http_status
        return result

    def _normalize_service_detection_result(
        self,
        result: Dict[str, Any],
        defect_type: str,
        request_id: Optional[str],
        trigger_source: str,
        *,
        http_status: Optional[int] = None,
        fallback_error: Optional[str] = None,
    ) -> Dict[str, Any]:
        result = dict(result)
        result["timestamp"] = time.time()
        result["request_id"] = request_id
        result["trigger_source"] = trigger_source
        result.setdefault("model_name", defect_type)
        result.setdefault("defect_type", defect_type)
        if http_status is not None:
            result["http_status"] = http_status

        if result.get("success", True) is not False:
            return result

        service_error = result.get("error")
        message = result.get("message")
        last_error = result.get("last_error")
        if service_error:
            result.setdefault("service_error", service_error)
            result.setdefault("error_code", service_error)
        error_msg = message or last_error or service_error or fallback_error
        if error_msg is None and http_status is not None:
            error_msg = f"Detection failed with HTTP {http_status}"
        if error_msg is None:
            error_msg = "AI detection failed"
        result["error"] = str(error_msg)
        return result

    def _resolve_pending_request(self, result: Dict[str, Any]) -> None:
        request_id = result.get("request_id")
        if not request_id:
            return
        fut = self._pending_request_futures.get(str(request_id))
        if fut is None or fut.done():
            return
        fut.set_result(result)

    def _get_detection_error_message(
        self, result: Dict[str, Any]
    ) -> Optional[str]:
        if result.get("success", True) is not False:
            return None
        error = (
            result.get("error") or
            result.get("message") or
            result.get("last_error") or
            result.get("service_error")
        )
        if error is None:
            return None
        defect_type = (
            result.get("model_name") or
            result.get("defect_type") or
            "unknown"
        )
        return f"AI Detection Error [{defect_type}]: {error}"

    def _notify_detection_error(self, result: Dict[str, Any]) -> None:
        message = self._get_detection_error_message(result)
        if message is None:
            return
        logging.warning(message)
        self.server.send_event("server:gcode_response", message)

    async def _publish_detection_result(
        self, result: Dict[str, Any]
    ) -> Dict[str, Any]:
        result.setdefault("timestamp", time.time())
        result.setdefault("trigger_source", TRIGGER_SOURCE_API)
        result.setdefault("request_id", None)
        result.setdefault("has_defect", False)
        result.setdefault("detections", [])
        if "model_name" not in result and "defect_type" in result:
            result["model_name"] = result["defect_type"]

        self.last_detection = result
        self.detection_history.append(result)
        if len(self.detection_history) > MAX_HISTORY_SIZE:
            self.detection_history.pop(0)

        self.server.send_event(
            "ai_detection:detection_complete", result
        )
        self._notify_detection_error(result)
        if result.get("has_defect", False):
            await self._handle_defect_detected(result)
        self._resolve_pending_request(result)
        return result

    async def _on_klippy_ready(self) -> None:
        """Handle Klipper ready event."""
        logging.info("AI Detection: Klipper is ready")
        await self._check_service_health()
        if self._is_printing():
            self._restart_scheduler("klippy_ready")
        else:
            self._send_status_changed("klippy_ready")

    def _on_klippy_disconnect(self) -> None:
        self._print_state = "disconnected"
        self._stop_scheduler("klippy_disconnect")
        self._cancel_first_layer_scan("klippy_disconnect")

    async def _on_job_state_changed(
        self,
        job_event: JobEvent,
        _prev_ps: Dict[str, Any],
        new_ps: Dict[str, Any]
    ) -> None:
        self._print_state = str(new_ps.get("state", str(job_event)))
        if job_event.is_printing:
            self._restart_scheduler(f"job_{job_event}")
            return
        if (
            job_event == JobEvent.PAUSED or
            job_event.finished or
            job_event == JobEvent.STANDBY
        ):
            self._stop_scheduler(f"job_{job_event}")
            if job_event.finished or job_event == JobEvent.STANDBY:
                self._cancel_first_layer_scan(f"job_{job_event}")
            return
        self._send_status_changed(f"job_{job_event}")

    def _is_scheduled_category(self, defect_type: str) -> bool:
        category_settings = self.categories.get(defect_type, {})
        return bool(
            self.enabled and
            defect_type not in TIME_SCHEDULE_DISABLED_DEFECT_TYPES and
            category_settings.get("enabled", False) and
            category_settings.get("scheduled", False)
        )

    def _cancel_scheduled_detection(self, defect_type: str) -> bool:
        handle = self._scheduler_handles.pop(defect_type, None)
        if handle is None:
            return False
        handle.cancel()
        self._clear_runtime_field(defect_type, "next_run_at")
        return True

    def _stop_scheduler(self, reason: str) -> None:
        changed = self._scheduler_active or bool(self._scheduler_handles)
        self._scheduler_active = False
        for defect_type in list(self._scheduler_handles.keys()):
            self._cancel_scheduled_detection(defect_type)
        for defect_type in SUPPORTED_DEFECT_TYPES:
            self._clear_runtime_field(defect_type, "next_run_at")
        if changed:
            self._send_status_changed(reason)

    def _schedule_next_detection(
        self, defect_type: str, delay: Optional[float] = None
    ) -> None:
        self._cancel_scheduled_detection(defect_type)
        if not self._scheduler_active or not self._is_scheduled_category(
            defect_type
        ):
            return
        category_settings = self.categories.get(defect_type, {})
        if delay is None:
            delay = max(
                10.0,
                float(category_settings.get("detection_interval", 300.0))
            )
        self._scheduler_handles[defect_type] = self.event_loop.delay_callback(
            delay, self._run_scheduled_detection, defect_type
        )
        self._set_runtime_state(
            defect_type, next_run_at=time.time() + delay
        )

    def _restart_scheduler(self, reason: str) -> None:
        should_run = self.enabled and self._is_printing()
        for defect_type in list(self._scheduler_handles.keys()):
            self._cancel_scheduled_detection(defect_type)
        self._scheduler_active = should_run
        if should_run:
            for defect_type in SUPPORTED_DEFECT_TYPES:
                if self._is_scheduled_category(defect_type):
                    self._schedule_next_detection(defect_type)
                else:
                    self._clear_runtime_field(defect_type, "next_run_at")
        else:
            for defect_type in SUPPORTED_DEFECT_TYPES:
                self._clear_runtime_field(defect_type, "next_run_at")
        self._send_status_changed(reason)

    async def _run_scheduled_detection(self, defect_type: str) -> None:
        self._scheduler_handles.pop(defect_type, None)
        self._clear_runtime_field(defect_type, "next_run_at")
        if not self._scheduler_active or not self._is_printing():
            return
        result = await self._trigger_macro_detection(
            defect_type, TRIGGER_SOURCE_SCHEDULER
        )
        if not result.get("success", False):
            logging.warning(
                "AI Detection scheduler run failed for %s: %s",
                defect_type,
                result.get("error", "unknown error")
            )
        if self._scheduler_active and self._is_printing():
            self._schedule_next_detection(defect_type)
            self._send_status_changed("scheduler_rescheduled")

    def _cancel_first_layer_scan(self, reason: str) -> None:
        task = self._first_layer_scan_task
        if task is None or task.done():
            return
        self._first_layer_scan_state["stop_reason"] = reason
        self._first_layer_scan_state["phase"] = "cancelling"
        if self._first_layer_scan_stop is not None:
            self._first_layer_scan_stop.set()
        task.cancel()
        self._send_status_changed("first_layer_scan_cancelled")

    def _reset_first_layer_scan_state(
        self, request_id: str, params: Dict[str, Any]
    ) -> None:
        self._first_layer_scan_state = {
            "active": True,
            "phase": "starting",
            "started_at": time.time(),
            "completed_at": None,
            "request_id": request_id,
            "defect_type": params.get(
                "defect_type", FIRST_LAYER_SCAN_DEFECT_TYPE
            ),
            "trigger_layer": params.get("trigger_layer"),
            "current_layer": params.get("current_layer"),
            "total_segments": 0,
            "current_segment": 0,
            "detections_run": 0,
            "last_detection": None,
            "blocking_detections": [],
            "stop_reason": None,
            "last_error": None,
        }

    def _finish_first_layer_scan_state(
        self, phase: str, reason: Optional[str] = None
    ) -> None:
        self._first_layer_scan_state["active"] = False
        self._first_layer_scan_state["phase"] = phase
        self._first_layer_scan_state["completed_at"] = time.time()
        if reason is not None:
            self._first_layer_scan_state["stop_reason"] = reason
        self._send_status_changed("first_layer_scan_finished")

    def _param_bool(
        self, params: Dict[str, Any], key: str, default: bool = False
    ) -> bool:
        value = params.get(key, default)
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return bool(value)
        if isinstance(value, str):
            return value.strip().lower() in {"1", "true", "yes", "on"}
        return default

    def _param_float(
        self, params: Dict[str, Any], key: str, default: float
    ) -> float:
        value = params.get(key, default)
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    def _axis_value(
        self, axis: Any, index: int, key: str, default: float
    ) -> float:
        try:
            if isinstance(axis, dict):
                return float(axis.get(key, default))
            return float(axis[index])
        except (IndexError, TypeError, ValueError):
            return default

    def _extract_active_polygons(
        self, exclude_object: Dict[str, Any]
    ) -> List[List[Tuple[float, float]]]:
        excluded: Set[str] = set(exclude_object.get("excluded_objects", []))
        polygons: List[List[Tuple[float, float]]] = []
        for obj in exclude_object.get("objects", []):
            if not isinstance(obj, dict):
                continue
            if str(obj.get("name", "")) in excluded:
                continue
            raw_polygon = obj.get("polygon")
            if not isinstance(raw_polygon, list) or len(raw_polygon) < 3:
                continue
            polygon: List[Tuple[float, float]] = []
            for point in raw_polygon:
                try:
                    polygon.append((float(point[0]), float(point[1])))
                except (IndexError, TypeError, ValueError):
                    polygon = []
                    break
            if len(polygon) >= 3:
                polygons.append(polygon)
        return polygons

    def _polygon_intervals_at_y(
        self, polygon: List[Tuple[float, float]], y_pos: float
    ) -> List[Tuple[float, float]]:
        intersections: List[float] = []
        plen = len(polygon)
        for idx in range(plen):
            x1, y1 = polygon[idx]
            x2, y2 = polygon[(idx + 1) % plen]
            if (y1 <= y_pos < y2) or (y2 <= y_pos < y1):
                intersections.append(
                    x1 + (y_pos - y1) * (x2 - x1) / (y2 - y1)
                )
        intersections.sort()
        return [
            (intersections[idx], intersections[idx + 1])
            for idx in range(0, len(intersections) - 1, 2)
        ]

    def _merge_intervals(
        self, intervals: List[Tuple[float, float]]
    ) -> List[Tuple[float, float]]:
        if not intervals:
            return []
        intervals = sorted((min(a, b), max(a, b)) for a, b in intervals)
        merged: List[Tuple[float, float]] = [intervals[0]]
        for start, end in intervals[1:]:
            last_start, last_end = merged[-1]
            if start <= last_end:
                merged[-1] = (last_start, max(last_end, end))
            else:
                merged.append((start, end))
        return merged

    def _split_scan_interval(
        self,
        y_pos: float,
        start_x: float,
        end_x: float,
        max_length: float
    ) -> List[Tuple[float, float, float]]:
        distance = abs(end_x - start_x)
        if distance <= max_length:
            return [(start_x, y_pos, end_x)]
        direction = 1.0 if end_x > start_x else -1.0
        segments: List[Tuple[float, float, float]] = []
        current = start_x
        while abs(end_x - current) > max_length:
            nxt = current + direction * max_length
            segments.append((current, y_pos, nxt))
            current = nxt
        segments.append((current, y_pos, end_x))
        return segments

    def _build_first_layer_scan_plan(
        self, params: Dict[str, Any], status: Dict[str, Any]
    ) -> Dict[str, Any]:
        toolhead = status.get("toolhead", {})
        axis_min = toolhead.get("axis_minimum", [0.0, 0.0, 0.0])
        axis_max = toolhead.get("axis_maximum", [0.0, 0.0, 0.0])
        x_min_limit = self._axis_value(axis_min, 0, "x", 0.0)
        y_min_limit = self._axis_value(axis_min, 1, "y", 0.0)
        x_max_limit = self._axis_value(axis_max, 0, "x", 0.0)
        y_max_limit = self._axis_value(axis_max, 1, "y", 0.0)

        margin = max(0.0, self._param_float(params, "bounds_margin", 0.0))
        stepover = max(0.1, self._param_float(params, "scan_stepover", 10.0))
        scan_speed = max(0.1, self._param_float(params, "scan_speed", 10.0))
        travel_speed = max(
            0.1, self._param_float(params, "travel_speed", 50.0)
        )
        detect_interval = max(
            0.1, self._param_float(params, "detect_interval", 5.0)
        )
        max_segment_duration = max(
            0.5,
            self._param_float(
                params, "max_segment_duration", detect_interval
            )
        )
        max_segment_length = max(1.0, scan_speed * max_segment_duration)
        min_segment = max(
            0.0, self._param_float(params, "min_scan_segment", 1.0)
        )
        explicit_bounds = self._param_bool(params, "explicit_bounds", False)
        bounds_known = self._param_bool(params, "bounds_known", False)
        use_polygons = (
            self._param_bool(params, "use_exclude_object_polygons", True) and
            not explicit_bounds
        )
        polygons = self._extract_active_polygons(
            status.get("exclude_object", {})
        )
        use_polygon_scan = bool(use_polygons and polygons)

        if use_polygon_scan:
            points = [pt for polygon in polygons for pt in polygon]
            raw_min_x = min(pt[0] for pt in points)
            raw_max_x = max(pt[0] for pt in points)
            raw_min_y = min(pt[1] for pt in points)
            raw_max_y = max(pt[1] for pt in points)
        elif bounds_known:
            raw_min_x = self._param_float(params, "min_x", x_min_limit)
            raw_min_y = self._param_float(params, "min_y", y_min_limit)
            raw_max_x = self._param_float(params, "max_x", x_max_limit)
            raw_max_y = self._param_float(params, "max_y", y_max_limit)
        else:
            return {
                "segments": [],
                "skip_reason": "bounds_unknown",
            }

        min_x = max(x_min_limit, raw_min_x - margin)
        max_x = min(x_max_limit, raw_max_x + margin)
        if use_polygon_scan:
            min_y = max(y_min_limit, raw_min_y)
            max_y = min(y_max_limit, raw_max_y)
        else:
            min_y = max(y_min_limit, raw_min_y - margin)
            max_y = min(y_max_limit, raw_max_y + margin)

        if max_x <= min_x or max_y <= min_y:
            return {
                "segments": [],
                "skip_reason": "invalid_bounds",
            }

        span_y = max_y - min_y
        pass_count = max(1, int((span_y / stepover) + 0.999999) + 1)
        segments: List[Tuple[float, float, float]] = []
        for pass_index in range(pass_count):
            y_pos = min(max_y, min_y + stepover * pass_index)
            left_to_right = pass_index % 2 == 0
            intervals: List[Tuple[float, float]] = []
            if use_polygon_scan:
                for polygon in polygons:
                    for start, end in self._polygon_intervals_at_y(
                        polygon, y_pos
                    ):
                        seg_min = max(x_min_limit, min(start, end) - margin)
                        seg_max = min(x_max_limit, max(start, end) + margin)
                        if seg_max - seg_min >= min_segment:
                            intervals.append((seg_min, seg_max))
                intervals = self._merge_intervals(intervals)
            else:
                intervals = [(min_x, max_x)]

            if not left_to_right:
                intervals = list(reversed(intervals))
            for start, end in intervals:
                scan_start, scan_end = (
                    (start, end) if left_to_right else (end, start)
                )
                segments.extend(
                    self._split_scan_interval(
                        y_pos, scan_start, scan_end, max_segment_length
                    )
                )

        return {
            "segments": segments,
            "skip_reason": None if segments else "empty_path",
            "scan_speed": scan_speed,
            "travel_speed": travel_speed,
            "detect_interval": detect_interval,
            "mode": "polygon" if use_polygon_scan else "bounds",
            "bounds": {
                "min_x": min_x,
                "min_y": min_y,
                "max_x": max_x,
                "max_y": max_y,
            },
            "polygon_count": len(polygons),
        }

    def _build_scan_segment_gcode(
        self,
        segment: Tuple[float, float, float],
        scan_speed: float,
        travel_speed: float
    ) -> str:
        start_x, y_pos, end_x = segment
        return (
            "G90\n"
            f"G0 X{start_x:.3f} Y{y_pos:.3f} F{travel_speed * 60:.1f}\n"
            f"G1 X{end_x:.3f} F{scan_speed * 60:.1f}\n"
            "M400"
        )

    async def _trigger_macro_detection(
        self, defect_type: str, trigger_source: str
    ) -> Dict[str, Any]:
        if defect_type not in SUPPORTED_DEFECT_TYPES:
            return await self._publish_detection_result(
                self._build_error_result(
                    defect_type,
                    f"Unsupported defect type: {defect_type}",
                    trigger_source=trigger_source,
                )
            )
        if not self.enabled:
            return await self._publish_detection_result(
                self._build_error_result(
                    defect_type,
                    "AI detection is disabled",
                    trigger_source=trigger_source,
                )
            )
        category_settings = self.categories.get(defect_type)
        if not category_settings or not category_settings.get("enabled", False):
            return await self._publish_detection_result(
                self._build_error_result(
                    defect_type,
                    f"Detection category '{defect_type}' is disabled",
                    trigger_source=trigger_source,
                )
            )
        if self._current_detection is not None or self._dispatch_request_id is not None:
            return await self._publish_detection_result(
                self._build_error_result(
                    defect_type,
                    "Another AI detection request is already in progress",
                    trigger_source=trigger_source,
                    busy=True,
                )
            )

        request_id = self._generate_request_id()
        fut = self.event_loop.create_future()
        self._pending_request_futures[request_id] = fut
        self._dispatch_request_id = request_id
        self._start_current_detection(defect_type, request_id, trigger_source)

        try:
            kapis: KlippyAPI = self.server.lookup_component("klippy_apis")
            script = (
                f"AI_DETECT TYPE={defect_type} "
                f"REQUEST_ID={request_id} SOURCE={trigger_source}"
            )
            await kapis.run_gcode(script)
        except Exception as e:
            error_result = self._build_error_result(
                defect_type,
                f"Failed to execute AI_DETECT macro: {e}",
                request_id=request_id,
                trigger_source=trigger_source,
            )
            await self._publish_detection_result(error_result)
            self._finish_current_detection(
                defect_type, request_id, error_result["error"]
            )
            self._pending_request_futures.pop(request_id, None)
            if self._dispatch_request_id == request_id:
                self._dispatch_request_id = None
            return error_result

        try:
            result = await asyncio.wait_for(
                fut, timeout=DETECTION_REQUEST_TIMEOUT
            )
        except asyncio.TimeoutError:
            result = await self._publish_detection_result(
                self._build_error_result(
                    defect_type,
                    "Timed out waiting for AI detection result",
                    request_id=request_id,
                    trigger_source=trigger_source,
                )
            )
        self._finish_current_detection(
            defect_type,
            request_id,
            None if result.get("success", False) else result.get("error")
        )
        self._pending_request_futures.pop(request_id, None)
        if self._dispatch_request_id == request_id:
            self._dispatch_request_id = None
        return result

    async def _remote_first_layer_scan_start(self, **kwargs: Any) -> None:
        """Start the Moonraker-driven first layer scan from a Klipper macro."""
        task = self._first_layer_scan_task
        if task is not None and not task.done():
            logging.info("AI first layer scan start ignored: already active")
            return
        params = dict(kwargs)
        self._first_layer_scan_task = self.event_loop.create_task(
            self._run_first_layer_scan(params)
        )

    def _remote_first_layer_scan_prepared(
        self, request_id: Optional[str] = None
    ) -> None:
        """Called by Klipper after first layer scan preparation completes."""
        request_id = str(request_id or "").strip()
        if not request_id:
            logging.warning(
                "AI first layer scan prepared signal ignored: "
                "missing request_id"
            )
            return
        fut = self._first_layer_scan_prepare_futures.get(request_id)
        if fut is None or fut.done():
            logging.debug(
                "AI first layer scan prepared signal ignored: "
                "no waiter for %s",
                request_id
            )
            return
        fut.set_result(True)

    async def _wait_first_layer_scan_prepared(
        self, request_id: str, fut: asyncio.Future
    ) -> None:
        try:
            await asyncio.wait_for(fut, timeout=FIRST_LAYER_PREPARE_TIMEOUT)
        except asyncio.TimeoutError as e:
            raise TimeoutError(
                "Timed out waiting for first layer scan preparation"
            ) from e

    async def _wait_for_warphead_detection_before_first_layer_scan(
        self
    ) -> bool:
        current = self._current_detection
        if current is None:
            return True
        if current.get("defect_type") != "warphead":
            return True
        if current.get("trigger_source") != TRIGGER_SOURCE_LAYER_CHANGE:
            return True

        request_id = current.get("request_id")
        if request_id is None:
            return True

        logging.info(
            "AI first layer scan waiting for warphead detection %s",
            request_id
        )
        start_time = time.time()
        while True:
            current = self._current_detection
            if current is None or current.get("request_id") != request_id:
                return True
            if time.time() - start_time >= DETECTION_REQUEST_TIMEOUT:
                logging.warning(
                    "AI first layer scan skipped: warphead detection %s "
                    "did not finish in time",
                    request_id
                )
                return False
            await asyncio.sleep(0.1)

    async def _first_layer_scan_detection_loop(
        self,
        defect_type: str,
        request_id: str,
        interval: float,
        stop_event: asyncio.Event
    ) -> None:
        detection_index = 0
        while not stop_event.is_set():
            detection_index += 1
            next_run_at = time.time() + interval
            detect_request_id = f"{request_id}_detect_{detection_index}"
            result = await self.detect_once(
                defect_type,
                request_id=detect_request_id,
                trigger_source=TRIGGER_SOURCE_FIRST_LAYER_SCAN,
            )
            self._first_layer_scan_state["detections_run"] = detection_index
            self._first_layer_scan_state["last_detection"] = result
            if result.get("last_error"):
                self._first_layer_scan_state["last_error"] = result.get(
                    "last_error"
                )

            high_conf = self._get_high_confidence_detections(result)
            if high_conf:
                self._first_layer_scan_state[
                    "blocking_detections"
                ] = high_conf
                self._first_layer_scan_state["stop_reason"] = "defect"
                stop_event.set()
                return

            if not result.get("success", False) and not result.get(
                "busy", False
            ):
                self._first_layer_scan_state["stop_reason"] = "error"
                self._first_layer_scan_state["last_error"] = (
                    result.get("error") or
                    result.get("message") or
                    result.get("last_error") or
                    "AI detection failed"
                )
                stop_event.set()
                return

            sleep_time = max(0.0, next_run_at - time.time())
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_time)
            except asyncio.TimeoutError:
                pass

    async def _run_first_layer_scan(self, params: Dict[str, Any]) -> None:
        request_id = self._generate_request_id()
        self._reset_first_layer_scan_state(request_id, params)
        self._first_layer_scan_stop = asyncio.Event()
        self._first_layer_scan_state["phase"] = "waiting_for_detection"
        self._send_status_changed("first_layer_scan_started")

        defect_type = str(
            params.get("defect_type", FIRST_LAYER_SCAN_DEFECT_TYPE)
        )
        detection_task: Optional[asyncio.Task] = None
        pause_started = False

        try:
            if not await self._wait_for_warphead_detection_before_first_layer_scan():
                self._finish_first_layer_scan_state(
                    "skipped", "pending_warphead_timeout"
                )
                return
            self._first_layer_scan_state["phase"] = "starting"

            if defect_type not in SUPPORTED_DEFECT_TYPES:
                self._first_layer_scan_state["last_error"] = (
                    f"Unsupported defect type: {defect_type}"
                )
                self._finish_first_layer_scan_state("skipped", "invalid_type")
                return
            if not self.enabled:
                self._finish_first_layer_scan_state("skipped", "disabled")
                return
            category = self.categories.get(defect_type, {})
            if not category.get("enabled", False):
                self._finish_first_layer_scan_state(
                    "skipped", "category_disabled"
                )
                return

            kapis: KlippyAPI = self.server.lookup_component("klippy_apis")
            status = await kapis.query_objects({
                "toolhead": ["axis_minimum", "axis_maximum"],
                "exclude_object": ["objects", "excluded_objects"],
                "print_stats": ["state"],
                "pause_resume": ["is_paused"],
            }, default={})

            print_state = status.get("print_stats", {}).get("state")
            is_paused = bool(
                status.get("pause_resume", {}).get("is_paused", False)
            )
            if not self._is_printing() and print_state != "printing":
                self._finish_first_layer_scan_state("skipped", "not_printing")
                return
            if is_paused:
                self._finish_first_layer_scan_state(
                    "skipped", "already_paused"
                )
                return

            plan = self._build_first_layer_scan_plan(params, status)
            segments: List[Tuple[float, float, float]] = plan["segments"]
            if not segments:
                self._finish_first_layer_scan_state(
                    "skipped", plan.get("skip_reason", "empty_path")
                )
                return

            scan_start_x, scan_start_y, _ = segments[0]
            prepare_script = (
                "_AI_FIRST_LAYER_SCAN_PREPARE "
                f"START_X={scan_start_x:.3f} "
                f"START_Y={scan_start_y:.3f} "
                f"REQUEST_ID={request_id}\n"
                f"_AI_FIRST_LAYER_SCAN_PREPARED REQUEST_ID={request_id}"
            )
            self._first_layer_scan_state.update({
                "phase": "pausing",
                "total_segments": len(segments),
                "mode": plan.get("mode"),
                "bounds": plan.get("bounds"),
                "polygon_count": plan.get("polygon_count", 0),
                "scan_start": {
                    "x": scan_start_x,
                    "y": scan_start_y,
                },
            })
            self._stop_scheduler("first_layer_scan_started")
            await kapis.run_gcode("PAUSE")
            pause_started = True

            self._first_layer_scan_state["phase"] = "preparing"
            prepare_future = self.event_loop.create_future()
            self._first_layer_scan_prepare_futures[
                request_id
            ] = prepare_future
            try:
                await kapis.run_gcode(prepare_script)
                await self._wait_first_layer_scan_prepared(
                    request_id, prepare_future
                )
            finally:
                self._first_layer_scan_prepare_futures.pop(request_id, None)

            self._first_layer_scan_state["phase"] = "scanning"
            detection_task = self.event_loop.create_task(
                self._first_layer_scan_detection_loop(
                    defect_type,
                    request_id,
                    float(plan["detect_interval"]),
                    self._first_layer_scan_stop,
                )
            )
            await asyncio.sleep(0)

            for index, segment in enumerate(segments, start=1):
                if self._first_layer_scan_stop.is_set():
                    break
                self._first_layer_scan_state["current_segment"] = index
                await kapis.run_gcode(
                    self._build_scan_segment_gcode(
                        segment,
                        float(plan["scan_speed"]),
                        float(plan["travel_speed"]),
                    )
                )

            if self._first_layer_scan_stop is not None:
                self._first_layer_scan_stop.set()
            if detection_task is not None and not detection_task.done():
                with contextlib.suppress(asyncio.CancelledError):
                    await detection_task

            stop_reason = self._first_layer_scan_state.get("stop_reason")
            if stop_reason == "defect":
                self._first_layer_scan_state["phase"] = "defect_found"
                await kapis.run_gcode("_AI_FIRST_LAYER_SCAN_ABORT")
                self._finish_first_layer_scan_state("paused", "defect")
                return
            if stop_reason == "error":
                self._first_layer_scan_state["phase"] = "error"
                await kapis.run_gcode("_AI_FIRST_LAYER_SCAN_ABORT")
                self._finish_first_layer_scan_state("paused", "error")
                return

            self._first_layer_scan_state["phase"] = "finishing"
            await kapis.run_gcode("_AI_FIRST_LAYER_SCAN_FINISH")
            await kapis.run_gcode("RESUME")
            self._finish_first_layer_scan_state("completed", "clean")

        except asyncio.CancelledError:
            if self._first_layer_scan_stop is not None:
                self._first_layer_scan_stop.set()
            if detection_task is not None and not detection_task.done():
                detection_task.cancel()
            self._first_layer_scan_state["last_error"] = "cancelled"
            self._finish_first_layer_scan_state("cancelled", "cancelled")
            raise
        except Exception as e:
            logging.exception("AI first layer scan failed")
            self._first_layer_scan_state["last_error"] = str(e)
            self._first_layer_scan_state["stop_reason"] = "error"
            with contextlib.suppress(Exception):
                if pause_started:
                    kapis = self.server.lookup_component("klippy_apis")
                    await kapis.run_gcode("_AI_FIRST_LAYER_SCAN_ABORT")
            self._finish_first_layer_scan_state(
                "paused" if pause_started else "error", "error"
            )
        finally:
            if detection_task is not None and not detection_task.done():
                detection_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await detection_task
            self._first_layer_scan_stop = None
            self._first_layer_scan_task = None

    async def _remote_detect(
        self,
        defect_type: str = "spaghetti",
        request_id: Optional[str] = None,
        trigger_source: str = TRIGGER_SOURCE_MANUAL
    ) -> None:
        """Called by Klipper macros via action_call_remote_method."""
        request_id = str(request_id or "").strip() or self._generate_request_id()
        trigger_source = self._normalize_trigger_source(trigger_source)

        owns_context = False
        if self._current_detection is None:
            self._start_current_detection(
                defect_type, request_id, trigger_source
            )
            owns_context = True
        elif self._current_detection.get("request_id") != request_id:
            busy_result = self._build_error_result(
                defect_type,
                "Another AI detection request is already in progress",
                request_id=request_id,
                trigger_source=trigger_source,
                busy=True,
            )
            await self._publish_detection_result(busy_result)
            return

        try:
            result = await self.detect_once(
                defect_type,
                request_id=request_id,
                trigger_source=trigger_source,
            )
            logging.info(
                "Remote detection for %s (%s): has_defect=%s",
                defect_type,
                trigger_source,
                result.get("has_defect", False)
            )
        finally:
            if owns_context:
                self._finish_current_detection(
                    defect_type,
                    request_id,
                    None if self.last_detection is None
                    else self.last_detection.get("error")
                )

    async def _check_service_health(self) -> Dict[str, Any]:
        """Check if the AI detection service is available."""
        try:
            response = await self.http_client.request(
                "GET",
                f"{self.base_url}/api/v1/health/ping",
                connect_timeout=5.0,
                request_timeout=10.0
            )
            if response.status_code == 200:
                self._service_available = True
                data = response.json()
                logging.debug(
                    f"AI Detection service health: {data}"
                )
                return {"success": True, "data": data}
            else:
                self._service_available = False
                return {
                    "success": False,
                    "error": f"HTTP {response.status_code}"
                }
        except Exception as e:
            self._service_available = False
            logging.warning(
                f"AI Detection service unreachable: {e}"
            )
            return {"success": False, "error": str(e)}

    async def detect_once(
        self,
        defect_type: str = "spaghetti",
        task_id: Optional[str] = None,
        request_id: Optional[str] = None,
        trigger_source: str = TRIGGER_SOURCE_API,
    ) -> Dict[str, Any]:
        """Perform a single detection using the AI service."""
        trigger_source = self._normalize_trigger_source(
            trigger_source, TRIGGER_SOURCE_API
        )
        if defect_type not in SUPPORTED_DEFECT_TYPES:
            return await self._publish_detection_result(
                self._build_error_result(
                    defect_type,
                    f"Unsupported defect type: {defect_type}. "
                    f"Supported types: {SUPPORTED_DEFECT_TYPES}",
                    request_id=request_id,
                    trigger_source=trigger_source,
                )
            )

        if not self.enabled:
            return await self._publish_detection_result(
                self._build_error_result(
                    defect_type,
                    "AI detection is disabled",
                    request_id=request_id,
                    trigger_source=trigger_source,
                )
            )

        category_settings = self.categories.get(defect_type)
        if not category_settings or not category_settings.get("enabled", False):
            return await self._publish_detection_result(
                self._build_error_result(
                    defect_type,
                    f"Detection category '{defect_type}' is disabled",
                    request_id=request_id,
                    trigger_source=trigger_source,
                )
            )

        if not self._service_available:
            await self._check_service_health()
            if not self._service_available:
                return await self._publish_detection_result(
                    self._build_error_result(
                        defect_type,
                        "AI service unavailable",
                        request_id=request_id,
                        trigger_source=trigger_source,
                        error_code=ERROR_CODE_SERVICE_UNAVAILABLE,
                    )
                )

        lock = self._detect_locks.get(defect_type)
        if lock is None:
            lock = asyncio.Lock()
            self._detect_locks[defect_type] = lock

        if lock.locked():
            return await self._publish_detection_result(
                self._build_error_result(
                    defect_type,
                    f"Detection for {defect_type} already in progress",
                    request_id=request_id,
                    trigger_source=trigger_source,
                    busy=True,
                )
            )

        async with lock:
            if task_id is None:
                task_id = (
                    f"moonraker_{int(time.time() * 1000)}_"
                    f"{uuid.uuid4().hex[:8]}"
                )

            try:
                response = await self.http_client.post(
                    f"{self.base_url}/api/v1/video/detect",
                    body={
                        "task_id": task_id,
                        "defect_type": defect_type
                    },
                    connect_timeout=5.0,
                    request_timeout=60.0
                )

                if response.status_code != 200:
                    error_msg = (
                        f"Detection failed with HTTP "
                        f"{response.status_code}"
                    )
                    try:
                        error_data = response.json()
                        result = self._normalize_service_detection_result(
                            error_data,
                            defect_type,
                            request_id,
                            trigger_source,
                            http_status=response.status_code,
                            fallback_error=error_msg,
                        )
                        return await self._publish_detection_result(result)
                    except Exception:
                        return await self._publish_detection_result(
                            self._build_error_result(
                                defect_type,
                                error_msg,
                                request_id=request_id,
                                trigger_source=trigger_source,
                                http_status=response.status_code,
                            )
                        )

                result = response.json()
                result = self._normalize_service_detection_result(
                    result,
                    defect_type,
                    request_id,
                    trigger_source,
                    http_status=response.status_code,
                )
                return await self._publish_detection_result(result)

            except Exception as e:
                logging.error(f"AI Detection failed: {e}")
                return await self._publish_detection_result(
                    self._build_error_result(
                        defect_type,
                        str(e),
                        request_id=request_id,
                        trigger_source=trigger_source,
                    )
                )

    def _get_high_confidence_detections(
        self, result: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """Filter detections using the category-specific threshold."""
        detections = result.get("detections", [])
        model_name = result.get("model_name", result.get("defect_type", ""))
        category_settings = self.categories.get(model_name, {})
        threshold = category_settings.get("confidence_threshold", 0.7)
        blocking_classes = category_settings.get("blocking_classes")
        ignore_classes = set(category_settings.get("ignore_classes", []))
        blocking_set = (
            set(blocking_classes)
            if isinstance(blocking_classes, list) and blocking_classes
            else None
        )
        return [
            detection for detection in detections
            if detection.get("confidence", 0) >= threshold and
            detection.get("class_name", "") not in ignore_classes and
            (
                blocking_set is None or
                detection.get("class_name", "") in blocking_set
            )
        ]

    def _is_printing(self) -> bool:
        """Return True when Klipper is actively printing."""
        job_state: Optional[JobState]
        job_state = self.server.lookup_component("job_state", None)
        if job_state is None or not hasattr(job_state, "get_last_stats"):
            return False
        try:
            last_stats = job_state.get_last_stats()
        except Exception:
            return False
        state = last_stats.get("state")
        if isinstance(state, str):
            self._print_state = state
        return state == "printing"

    def should_run_pre_print_check(
        self, defect_type: str = "foreignBody"
    ) -> bool:
        """Return True when a pre-print check should run for a category."""
        category_settings = self.categories.get(defect_type)
        return bool(
            self.enabled and
            defect_type in PRE_PRINT_ONLY_DEFECT_TYPES and
            category_settings and
            category_settings.get("enabled", False)
        )

    async def run_pre_print_check(
        self, defect_type: str = "foreignBody"
    ) -> Dict[str, Any]:
        """Run a blocking pre-print check for categories like foreignBody."""
        result = await self._trigger_macro_detection(
            defect_type, TRIGGER_SOURCE_PRE_PRINT
        )
        result.setdefault("pre_print_skipped", False)
        result.setdefault("skip_reason", None)
        if not result.get("success", False):
            if result.get("error_code") == ERROR_CODE_SERVICE_UNAVAILABLE:
                result["pre_print_blocked"] = False
                result["blocking_detections"] = []
                result["pre_print_skipped"] = True
                result["skip_reason"] = ERROR_CODE_SERVICE_UNAVAILABLE
                return result
            result["pre_print_blocked"] = True
            result["blocking_detections"] = []
            return result

        blocking_detections = self._get_high_confidence_detections(result)
        result["blocking_detections"] = blocking_detections
        result["pre_print_blocked"] = bool(blocking_detections)
        return result

    async def _handle_defect_detected(
        self, result: Dict[str, Any]
    ) -> None:
        """Handle detected defects — check confidence and
        optionally pause print.
        """
        high_conf_detections = self._get_high_confidence_detections(result)

        if not high_conf_detections:
            logging.debug("Defects detected but below confidence threshold")
            return

        defect_names = [
            d.get("class_name", "unknown")
            for d in high_conf_detections
        ]
        logging.warning(
            f"AI Detection: High confidence defects "
            f"detected: {defect_names}"
        )

        # Send defect notification
        notification_data = {
            "detections": high_conf_detections,
            "model_name": result.get("model_name"),
            "task_id": result.get("task_id"),
            "request_id": result.get("request_id"),
            "trigger_source": result.get("trigger_source"),
            "timestamp": result.get("timestamp"),
            "output_path": result.get("output_path")
        }
        self.server.send_event(
            "ai_detection:defect_detected", notification_data
        )

        # Pause print only while actively printing.  Pre-print checks should
        # block the job start instead of leaving the printer in a paused state.
        if self.pause_on_defect:
            if result.get("trigger_source") == TRIGGER_SOURCE_FIRST_LAYER_SCAN:
                logging.info(
                    "AI Detection: first layer scan defect will be handled "
                    "by the scan controller"
                )
                return
            if not self._is_printing():
                logging.info(
                    "AI Detection: defect found while printer idle, "
                    "skipping PAUSE"
                )
                return
            try:
                kapis: KlippyAPI = self.server.lookup_component(
                    "klippy_apis"
                )
                await kapis.run_gcode("PAUSE")
                logging.warning(
                    f"Print paused due to detected defect: "
                    f"{result.get('model_name')}"
                )
            except Exception as e:
                logging.error(f"Failed to pause print: {e}")

    # API Request Handlers

    async def _handle_status_request(
        self, web_request: WebRequest
    ) -> Dict[str, Any]:
        """Handle GET /server/ai_detection/status."""
        health = await self._check_service_health()
        return self._build_status_payload(health)

    async def _handle_detect_request(
        self, web_request: WebRequest
    ) -> Dict[str, Any]:
        """Handle POST /server/ai_detection/detect."""
        defect_type = web_request.get_str(
            "defect_type", "spaghetti"
        )
        task_id = web_request.get_str("task_id", None)
        request_id = web_request.get_str("request_id", None)
        trigger_source = web_request.get_str(
            "trigger_source", TRIGGER_SOURCE_API
        )
        return await self.detect_once(
            defect_type,
            task_id,
            request_id=request_id,
            trigger_source=trigger_source,
        )

    async def _handle_history_request(
        self, web_request: WebRequest
    ) -> Dict[str, Any]:
        """Handle GET /server/ai_detection/history."""
        limit = web_request.get_int("limit", 20)
        offset = web_request.get_int("offset", 0)

        total = len(self.detection_history)
        end_idx = total - offset
        start_idx = max(0, end_idx - limit)
        history_slice = list(reversed(
            self.detection_history[start_idx:end_idx]
        ))

        return {
            "history": history_slice,
            "records": history_slice,
            "total": total,
            "limit": limit,
            "offset": offset
        }

    async def _handle_settings_request(
        self, web_request: WebRequest
    ) -> Dict[str, Any]:
        """Handle GET/POST /server/ai_detection/settings."""
        if web_request.get_request_type() == RequestType.GET:
            return {
                "enabled": self.enabled,
                "categories": self.categories,
                "pause_on_defect": self.pause_on_defect,
                "base_url": self.base_url
            }

        # POST - update settings
        args = web_request.get_args()

        if "enabled" in args:
            self.enabled = web_request.get_boolean("enabled")

        if "categories" in args:
            categories = web_request.get("categories")
            # Validate categories structure
            if not isinstance(categories, dict):
                raise self.server.error("categories must be a dict", 400)

            for cat_name, cat_settings in categories.items():
                if cat_name not in SUPPORTED_DEFECT_TYPES:
                    raise self.server.error(
                        f"Invalid category: {cat_name}. "
                        f"Supported: {SUPPORTED_DEFECT_TYPES}",
                        400
                    )
                if not isinstance(cat_settings, dict):
                    raise self.server.error(
                        f"Category settings for {cat_name} must be a dict",
                        400
                    )
                # Validate threshold
                threshold = cat_settings.get("confidence_threshold", 0.7)
                if not 0.0 <= threshold <= 1.0:
                    raise self.server.error(
                        f"confidence_threshold for {cat_name} must be "
                        f"between 0.0 and 1.0",
                        400
                    )
                # Validate detection_interval
                interval = cat_settings.get("detection_interval", 300.0)
                if not isinstance(interval, (int, float)) or interval < 10.0:
                    raise self.server.error(
                        f"detection_interval for {cat_name} must be >= 10.0",
                        400
                    )
                for class_filter in ("blocking_classes", "ignore_classes"):
                    if class_filter in cat_settings and not isinstance(
                        cat_settings[class_filter], list
                    ):
                        raise self.server.error(
                            f"{class_filter} for {cat_name} must be a list",
                            400
                        )
                if cat_name in TIME_SCHEDULE_DISABLED_DEFECT_TYPES:
                    cat_settings["scheduled"] = False

            self.categories = categories
            self._apply_category_defaults()
            self._normalize_categories()

        if "pause_on_defect" in args:
            self.pause_on_defect = web_request.get_boolean(
                "pause_on_defect"
            )

        await self._save_settings_to_db()
        self._restart_scheduler("settings_updated")

        return {
            "status": "ok",
            "settings": {
                "enabled": self.enabled,
                "categories": self.categories,
                "pause_on_defect": self.pause_on_defect,
            }
        }

    async def _handle_service_status_request(
        self, web_request: WebRequest
    ) -> Dict[str, Any]:
        """Handle GET /server/ai_detection/service_status."""
        try:
            response = await self.http_client.request(
                "GET",
                f"{self.base_url}/api/v1/status",
                connect_timeout=5.0,
                request_timeout=10.0
            )
            if response.status_code == 200:
                return response.json()
            else:
                return {
                    "success": False,
                    "error": f"HTTP {response.status_code}"
                }
        except Exception as e:
            return {"success": False, "error": str(e)}

    async def _handle_models_request(
        self, web_request: WebRequest
    ) -> Dict[str, Any]:
        """Handle GET /server/ai_detection/models."""
        try:
            response = await self.http_client.request(
                "GET",
                f"{self.base_url}/api/v1/models",
                connect_timeout=5.0,
                request_timeout=10.0
            )
            if response.status_code == 200:
                return response.json()
            else:
                return {
                    "success": False,
                    "error": f"HTTP {response.status_code}"
                }
        except Exception as e:
            return {"success": False, "error": str(e)}

    async def _handle_video_streams_request(
        self, web_request: WebRequest
    ) -> Dict[str, Any]:
        """Handle GET /server/ai_detection/video_streams.

        Proxies the Sentinel video stream status API so that
        frontends can display which camera is bound to which
        detection category.
        """
        try:
            response = await self.http_client.request(
                "GET",
                f"{self.base_url}/api/v1/video/status",
                connect_timeout=5.0,
                request_timeout=10.0
            )
            if response.status_code == 200:
                return response.json()
            else:
                return {
                    "success": False,
                    "error": f"HTTP {response.status_code}"
                }
        except Exception as e:
            return {"success": False, "error": str(e)}


def load_component(config: ConfigHelper) -> AIDetection:
    return AIDetection(config)
