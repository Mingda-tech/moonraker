"""
Moonraker Feeder Manager Component

将此文件放置到 ~/moonraker/moonraker/components/feeder_manager.py

在 moonraker.conf 中添加:
[feeder_manager]
can_interface: can1
can_bitrate: 1000000

CAN协议参考: docs/CAN_Protocol.md
"""

from __future__ import annotations
import logging
import asyncio
import threading
import time

# CAN消息ID定义
CAN_ID_HANDSHAKE_REQ = 0x3F0   # 打印机→送料器 握手请求
CAN_ID_HANDSHAKE_RSP = 0x3F1   # 送料器→打印机 握手响应
CAN_ID_COMMAND = 0x10A          # 打印机→送料器 命令
CAN_ID_RESPONSE = 0x10B         # 送料器→打印机 响应
KLIPPER_DEFAULT_CAN_INTERFACE = "can0"
FEEDER_DEFAULT_CAN_INTERFACE = "can1"

# 命令码定义
CMD_PRINT_PRINTING = 0x04
CMD_PRINT_COMPLETE = 0x05
CMD_PRINT_PAUSED = 0x06
CMD_PRINT_CANCELLED = 0x07
CMD_PRINT_IDLE = 0x08
CMD_PRINT_ERROR = 0x09
CMD_HEARTBEAT = 0x0A

CMD_VALVE_CONTROL = 0x20
CMD_GET_STATUS = 0x30
CMD_GET_FILAMENT = 0x40
CMD_GET_PRESSURE = 0x50
CMD_GET_ULTRASONIC = 0x60

# 响应码定义
RSP_HEARTBEAT = 0x05
RSP_VALVE_STATUS = 0x21
RSP_GENERAL_STATUS = 0x31
RSP_FILAMENT_STATUS = 0x41
RSP_PRESSURE = 0x51
RSP_ULTRASONIC = 0x61

# 主动通知码
NOTIFY_FILAMENT_RUNOUT = 0x1A
NOTIFY_LOW_MATERIAL = 0x1B
NOTIFY_PRESSURE_FAULT = 0x1C
NOTIFY_FEED_FAILED = 0x1D

HEAD2_FILAMENT_INDEX = 2
HEAD2_RUNOUT_CHANNEL = 2
DEFAULT_HEAD2_RUNOUT_PAUSE_TIMEOUT = 30.0


def _lookup_option_ci(mapping: dict, key: str) -> str | None:
    if not isinstance(mapping, dict):
        return None
    if key in mapping:
        val = mapping[key]
    else:
        target = key.lower()
        val = None
        for k, v in mapping.items():
            if isinstance(k, str) and k.lower() == target:
                val = v
                break
    if val is None:
        return None
    text = str(val).strip()
    return text or None


def extract_klipper_can_interfaces(
    configfile: object,
) -> tuple[bool, dict[str, list[str]]]:
    """Extract Klipper CAN interface ownership from a Moonraker configfile object."""
    if not isinstance(configfile, dict):
        return False, {}

    raw_config = configfile.get("config")
    raw_settings = configfile.get("settings")
    has_config = isinstance(raw_config, dict) and bool(raw_config)
    has_settings = isinstance(raw_settings, dict) and bool(raw_settings)
    if not has_config and not has_settings:
        return False, {}

    settings_by_lower: dict[str, dict] = {}
    if has_settings:
        for sec_name, sec_opts in raw_settings.items():
            if isinstance(sec_name, str) and isinstance(sec_opts, dict):
                settings_by_lower[sec_name.lower()] = sec_opts

    merged_sections: dict[str, tuple[str, dict]] = {}
    if has_config:
        for sec_name, sec_opts in raw_config.items():
            if not isinstance(sec_name, str) or not isinstance(sec_opts, dict):
                continue
            key = sec_name.lower()
            combined = dict(settings_by_lower.get(key, {}))
            combined.update(sec_opts)
            merged_sections[key] = (sec_name, combined)

    if has_settings:
        for sec_name, sec_opts in raw_settings.items():
            if not isinstance(sec_name, str) or not isinstance(sec_opts, dict):
                continue
            key = sec_name.lower()
            if key not in merged_sections:
                merged_sections[key] = (sec_name, dict(sec_opts))

    owners: dict[str, list[str]] = {}
    for display_name, opts in merged_sections.values():
        if not _lookup_option_ci(opts, "canbus_uuid"):
            continue
        raw_iface = _lookup_option_ci(opts, "canbus_interface")
        iface = (raw_iface or KLIPPER_DEFAULT_CAN_INTERFACE).strip().lower()
        sections = owners.setdefault(iface, [])
        if display_name not in sections:
            sections.append(display_name)
    return True, owners


class FeederManager:
    """送料模块管理器 - 处理CAN通信"""

    def __init__(self, config) -> None:
        self.server = config.get_server()
        self.event_loop = self.server.get_event_loop()
        self.can_interface = (
            str(config.get('can_interface', FEEDER_DEFAULT_CAN_INTERFACE)).strip().lower()
            or FEEDER_DEFAULT_CAN_INTERFACE
        )
        self.can_bitrate = config.getint('can_bitrate', 1000000)
        self._can_conflict_owners: list[str] = []
        self.head2_runout_pause_timeout = config.getfloat(
            'head2_runout_pause_timeout',
            DEFAULT_HEAD2_RUNOUT_PAUSE_TIMEOUT,
            minval=0.0
        )

        self.connected = False
        self.bus = None
        self.running = False
        self.reader_thread = None
        self.heartbeat_thread = None
        self.last_heartbeat = 0.0
        self._filament_valid = [False, False, False]
        self._head2_pause_lock = threading.Lock()
        self._head2_runout_timer = None
        self._head2_runout_deadline = 0.0
        self._head2_pause_inflight = False

        # 打印状态跟踪
        self.print_state = "standby"  # standby, printing, paused, complete, cancelled, error

        self.status = {
            "connected": False,
            "valves": [False, False, False, False],
            "valve_modes": [0, 0, 0, 0],
            "filament": [False, False, False],
            "pressure": 0,
            "pressure_valid": False,
            "ultrasonic": [0, 0],
            "ultrasonic_valid": [False, False],
            "ultrasonic_distance": [0, 0],
            "print_state": "standby",
            "run_mode": 0,  # 0=自动模式, 1=手动模式
        }

        # 注册API
        self.server.register_endpoint(
            "/machine/feeder/status", ["GET"], self._handle_status_request
        )
        self.server.register_endpoint(
            "/machine/feeder/command", ["POST"], self._handle_command_request
        )

        # 注册事件
        self.server.register_event_handler(
            "server:klippy_ready", self._on_klippy_ready
        )
        self.server.register_event_handler(
            "server:klippy_shutdown", self._on_klippy_shutdown
        )
        self.server.register_event_handler(
            "server:status_update", self._on_status_update
        )

        # 注册通知名称，允许客户端订阅
        # 注意: 事件名格式为 "component:event_name"，会变成 "notify_event_name"
        # 使用 "feeder_status_changed" 避免与 Klipper 的 "status_update" 冲突
        self.server.register_notification("feeder_manager:feeder_status_changed")

        logging.info(f"FeederManager initialized: {self.can_interface}")

    async def _check_can_interface_safe(self, kapis) -> bool:
        """Verify target CAN interface is not owned by any Klipper MCU before sending 0x3F0/0x10A."""
        try:
            result = await kapis.query_objects({"configfile": ["config", "settings"]})
        except Exception as e:
            self._can_conflict_owners = []
            logging.error(
                "FeederManager: Failed to query Klipper configfile; refusing to open "
                "CAN interface '%s' to prevent MCU ID collision: %s",
                self.can_interface,
                e,
            )
            return False

        configfile = result.get("configfile") if isinstance(result, dict) else None
        verified, owners = extract_klipper_can_interfaces(configfile)
        if not verified:
            self._can_conflict_owners = []
            logging.error(
                "FeederManager: Klipper configfile unavailable; refusing to open "
                "CAN interface '%s' to prevent MCU ID collision",
                self.can_interface,
            )
            return False

        conflicting = owners.get(self.can_interface, [])
        if conflicting:
            self._can_conflict_owners = list(conflicting)
            logging.error(
                "FeederManager: Refusing to open CAN interface '%s' because it is owned "
                "by Klipper (%s). Default convention: Klipper uses %s, feeder uses %s.",
                self.can_interface,
                ", ".join(conflicting),
                KLIPPER_DEFAULT_CAN_INTERFACE,
                FEEDER_DEFAULT_CAN_INTERFACE,
            )
            return False

        self._can_conflict_owners = []
        return True

    async def _on_klippy_ready(self) -> None:
        logging.info("FeederManager: Klippy ready, validating CAN interface...")
        kapis = self.server.lookup_component('klippy_apis')
        if await self._check_can_interface_safe(kapis):
            self._connect_can()
        elif self.bus:
            self._disconnect_can()

        # 订阅 Klipper 的 print_stats 状态
        try:
            await kapis.subscribe_objects({"print_stats": ["state"]})
            logging.debug("FeederManager: Subscribed to print_stats")
        except Exception as e:
            logging.error(f"FeederManager: Failed to subscribe print_stats: {e}")

    async def _on_klippy_shutdown(self) -> None:
        logging.info("FeederManager: Klippy shutdown")
        self._disconnect_can()

    async def _on_status_update(self, status: dict) -> None:
        """处理 Klipper 状态更新事件

        监听 print_stats.state 变化，并发送相应命令给送料系统

        状态映射:
        - standby -> CMD_PRINT_IDLE (0x08)
        - printing -> CMD_PRINT_PRINTING (0x04)
        - paused -> CMD_PRINT_PAUSED (0x06)
        - complete -> CMD_PRINT_COMPLETE (0x05)
        - cancelled -> CMD_PRINT_CANCELLED (0x07)
        - error -> CMD_PRINT_ERROR (0x09)
        """
        # 检查是否有 print_stats 状态更新
        if "print_stats" not in status:
            return

        print_stats = status["print_stats"]
        if "state" not in print_stats:
            return

        new_state = print_stats["state"]

        # 状态没有变化则不处理
        if new_state == self.print_state:
            return

        prev_state = self.print_state
        logging.info(f"FeederManager: Print state changed: {prev_state} -> {new_state}")

        # 更新内部状态
        self.print_state = new_state
        self.status["print_state"] = new_state
        self._update_head2_runout_pause_monitor()

        # 状态到命令码的映射
        state_cmd_map = {
            "standby": CMD_PRINT_IDLE,
            "printing": CMD_PRINT_PRINTING,
            "paused": CMD_PRINT_PAUSED,
            "complete": CMD_PRINT_COMPLETE,
            "cancelled": CMD_PRINT_CANCELLED,
            "error": CMD_PRINT_ERROR,
        }

        cmd = state_cmd_map.get(new_state)
        if cmd is not None:
            self._send_print_state_command(cmd)
        else:
            logging.warning(f"FeederManager: Unknown print state: {new_state}")

        # 通知状态更新
        self._notify_status_update()

    def _send_print_state_command(self, cmd: int, extruder_id: int = 0) -> None:
        """发送打印状态命令给送料系统

        命令格式: [命令码, 挤出机ID, 0, 0, 0, 0, 0, 0]
        """
        if not self.connected:
            logging.debug("FeederManager: Cannot send print state - not connected")
            return

        cmd_names = {
            CMD_PRINT_PRINTING: "PRINTING",
            CMD_PRINT_COMPLETE: "COMPLETE",
            CMD_PRINT_PAUSED: "PAUSED",
            CMD_PRINT_CANCELLED: "CANCELLED",
            CMD_PRINT_IDLE: "IDLE",
            CMD_PRINT_ERROR: "ERROR",
        }

        data = bytes([cmd, extruder_id, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00])
        self._send_can_message(CAN_ID_COMMAND, data)
        logging.debug(
            f"FeederManager: >>> PRINT_STATE [{cmd_names.get(cmd, hex(cmd))}] "
            f"extruder={extruder_id}"
        )

    def _connect_can(self) -> bool:
        try:
            import can
            self.bus = can.Bus(
                interface='socketcan',
                channel=self.can_interface,
                bitrate=self.can_bitrate
            )
            logging.info(f"FeederManager: CAN bus connected: {self.can_interface}")

            self.running = True

            # 使用线程读取CAN消息
            self.reader_thread = threading.Thread(target=self._can_reader_thread, daemon=True)
            self.reader_thread.start()

            # 心跳线程
            self.heartbeat_thread = threading.Thread(target=self._heartbeat_thread, daemon=True)
            self.heartbeat_thread.start()

            # 发送握手
            self._send_handshake()
            return True

        except ImportError:
            logging.error("FeederManager: python-can library not installed")
            return False
        except Exception as e:
            logging.error(f"FeederManager: CAN connect failed: {e}")
            return False

    def _disconnect_can(self) -> None:
        self.running = False
        self._cancel_head2_runout_pause("CAN disconnected")
        self._filament_valid = [False, False, False]
        if self.bus:
            self.bus.shutdown()
            self.bus = None
        self.connected = False
        self.status["connected"] = False
        logging.info("FeederManager: CAN disconnected")

    def _head2_has_known_runout(self) -> bool:
        return (
            self._filament_valid[HEAD2_FILAMENT_INDEX] and
            not self.status["filament"][HEAD2_FILAMENT_INDEX]
        )

    def _update_head2_runout_pause_monitor(self) -> None:
        if self.print_state == "printing" and self._head2_has_known_runout():
            self._arm_head2_runout_pause_timer()
            return

        if self._filament_valid[HEAD2_FILAMENT_INDEX]:
            if self.status["filament"][HEAD2_FILAMENT_INDEX]:
                reason = "head2 filament restored"
            else:
                reason = f"print state changed to {self.print_state}"
        else:
            reason = "head2 filament state unknown"
        self._cancel_head2_runout_pause(reason)

    def _arm_head2_runout_pause_timer(self) -> None:
        with self._head2_pause_lock:
            if self._head2_runout_timer is not None or self._head2_pause_inflight:
                return
            deadline = time.monotonic() + self.head2_runout_pause_timeout
            timer = threading.Timer(
                self.head2_runout_pause_timeout,
                self._handle_head2_runout_timeout,
                args=(deadline,)
            )
            timer.daemon = True
            self._head2_runout_timer = timer
            self._head2_runout_deadline = deadline
        logging.warning(
            "FeederManager: Head2 filament missing during printing, "
            "will pause in %.1fs if not restored",
            self.head2_runout_pause_timeout
        )
        timer.start()

    def _cancel_head2_runout_pause(self, reason: str) -> None:
        timer = None
        with self._head2_pause_lock:
            timer = self._head2_runout_timer
            if timer is None:
                return
            self._head2_runout_timer = None
            self._head2_runout_deadline = 0.0
        timer.cancel()
        logging.debug(
            "FeederManager: Cancelled head2 runout pause timer (%s)",
            reason
        )

    def _handle_head2_runout_timeout(self, deadline: float) -> None:
        should_pause = False
        with self._head2_pause_lock:
            if self._head2_runout_deadline != deadline:
                return
            self._head2_runout_timer = None
            self._head2_runout_deadline = 0.0
            should_pause = (
                not self._head2_pause_inflight and
                self.print_state == "printing" and
                self._head2_has_known_runout()
            )
            if should_pause:
                self._head2_pause_inflight = True
        if not should_pause:
            return

        logging.warning(
            "FeederManager: Head2 filament missing for %.1fs during "
            "printing, requesting Klipper pause",
            self.head2_runout_pause_timeout
        )
        try:
            fut = asyncio.run_coroutine_threadsafe(
                self._pause_print_due_to_head2_runout(),
                self.event_loop.aioloop
            )
        except Exception as e:
            logging.error(
                "FeederManager: Failed to schedule head2 runout pause: %s",
                e
            )
            with self._head2_pause_lock:
                self._head2_pause_inflight = False
            self._update_head2_runout_pause_monitor()
            return
        fut.add_done_callback(self._handle_head2_pause_result)

    def _handle_head2_pause_result(self, fut) -> None:
        retry = False
        try:
            result = fut.result()
            if result is None:
                retry = True
                logging.error(
                    "FeederManager: Head2 runout pause request did not "
                    "complete successfully"
                )
        except Exception as e:
            retry = True
            logging.error(
                "FeederManager: Head2 runout pause request failed: %s",
                e
            )
        finally:
            with self._head2_pause_lock:
                self._head2_pause_inflight = False
        if retry:
            self._update_head2_runout_pause_monitor()

    async def _pause_print_due_to_head2_runout(self):
        if self.print_state != "printing":
            logging.debug(
                "FeederManager: Skip head2 runout pause, print state is %s",
                self.print_state
            )
            return "skipped"
        if not self._head2_has_known_runout():
            logging.debug(
                "FeederManager: Skip head2 runout pause, filament already restored"
            )
            return "skipped"
        kapis = self.server.lookup_component('klippy_apis')
        return await kapis.pause_print(None)

    def _send_handshake(self) -> None:
        data = bytes([0x01, 0xF0, 0x10, 0x00, 0x00, 0x06, 0x01, 0x05])
        self._send_can_message(CAN_ID_HANDSHAKE_REQ, data)
        logging.debug("FeederManager: Handshake sent")

    def _send_can_message(self, can_id: int, data: bytes) -> None:
        if not self.bus:
            logging.debug("FeederManager: TX failed - bus not connected")
            return
        try:
            import can
            msg = can.Message(arbitration_id=can_id, data=data, is_extended_id=False)
            self.bus.send(msg)
            hex_str = ' '.join(f'{b:02X}' for b in data)
            logging.debug(f"FeederManager: TX [0x{can_id:03X}] {hex_str}")
        except Exception as e:
            logging.error(f"FeederManager: CAN send error: {e}")

    def _can_reader_thread(self) -> None:
        """CAN消息读取线程"""
        logging.debug("FeederManager: CAN reader thread started")
        while self.running:
            try:
                if not self.bus:
                    time.sleep(0.1)
                    continue

                msg = self.bus.recv(timeout=0.1)
                if msg:
                    self._process_can_message(msg)

            except Exception as e:
                logging.error(f"FeederManager: CAN reader error: {e}")
                time.sleep(1)

        logging.debug("FeederManager: CAN reader thread stopped")

    def _process_can_message(self, msg) -> None:
        can_id = msg.arbitration_id
        data = bytes(msg.data)

        if can_id == CAN_ID_HANDSHAKE_RSP:
            if len(data) >= 1 and data[0] == 0x05:
                self.connected = True
                self.status["connected"] = True
                logging.info("FeederManager: Handshake successful - connected!")

        elif can_id == CAN_ID_RESPONSE:
            self._process_response(data)

    def _process_response(self, data: bytes) -> None:
        if len(data) < 1:
            return

        code = data[0]
        hex_str = ' '.join(f'{b:02X}' for b in data)

        if code == RSP_HEARTBEAT:
            # 心跳响应 [0x05, 0x00, 0xFA, 0xE2, 0x7E]
            self.last_heartbeat = time.time()
            was_connected = self.connected
            self.connected = True
            self.status["connected"] = True
            logging.debug(f"FeederManager: <<< HEARTBEAT [{hex_str}]")
            logging.debug("    response_code=0x05, connection healthy")
            if not was_connected:
                self._notify_status_update()  # 连接状态变化时通知

        elif code == RSP_VALVE_STATUS and len(data) >= 6:
            # 电磁阀状态 [0x21, 阀门ID, 状态, 模式, 全部模式, 打开结果]
            valve_id = data[1]
            valve_state = bool(data[2])
            valve_mode = data[3]
            all_modes = data[4]
            open_result = data[5]
            valve_names = [
                "hopper valve",
                "dryer valve",
                "intermediate tube valve",
                "blowback valve",
            ]
            mode_names = {0: "auto", 1: "manual"}
            result_names = {
                0: "success",
                1: "low pressure",
                2: "invalid id",
                3: "cooling down",
            }

            if valve_id < 4:
                self.status["valves"][valve_id] = valve_state
                self.status["valve_modes"][valve_id] = valve_mode

            logging.debug(f"FeederManager: <<< VALVE_STATUS [{hex_str}]")
            logging.debug(
                f"    valve_id={valve_id} "
                f"({valve_names[valve_id] if valve_id < 4 else 'unknown'})"
            )
            logging.debug(
                f"    state={'open' if valve_state else 'closed'}, "
                f"mode={mode_names.get(valve_mode, valve_mode)}"
            )
            logging.debug(f"    result={result_names.get(open_result, open_result)}")
            self._notify_status_update()

        elif code == RSP_GENERAL_STATUS and len(data) >= 4:
            # 通用状态 [0x31, 阀门状态位, 耗材状态位, 运行模式]
            valve_bits = data[1]
            filament_bits = data[2]
            run_mode = data[3]  # 0=自动模式, 1=手动模式
            for i in range(4):
                self.status["valves"][i] = bool(valve_bits & (1 << i))
            for i in range(3):
                self.status["filament"][i] = bool(filament_bits & (1 << i))
                self._filament_valid[i] = True
            self.status["run_mode"] = run_mode

            mode_names = {0: "auto", 1: "manual"}
            logging.debug(f"FeederManager: <<< GENERAL_STATUS [{hex_str}]")
            logging.debug(
                f"    valve_bits=0x{valve_bits:02X}: "
                f"hopper={'open' if valve_bits & 1 else 'closed'}, "
                f"dryer={'open' if valve_bits & 2 else 'closed'}, "
                f"intermediate_tube={'open' if valve_bits & 4 else 'closed'}, "
                f"blowback={'open' if valve_bits & 8 else 'closed'}"
            )
            logging.debug(
                f"    filament_bits=0x{filament_bits:02X}: "
                f"X1(dryer)={'present' if filament_bits & 1 else 'missing'}, "
                f"X2(toolhead 1)={'present' if filament_bits & 2 else 'missing'}, "
                f"X3(toolhead 2)={'present' if filament_bits & 4 else 'missing'}"
            )
            logging.debug(
                f"    run_mode=0x{run_mode:02X} "
                f"({mode_names.get(run_mode, 'unknown')})"
            )
            self._update_head2_runout_pause_monitor()
            self._notify_status_update()

        elif code == RSP_FILAMENT_STATUS and len(data) >= 5:
            # 耗材状态 [0x41, 全部传感器位, X1, X2, X3]
            all_bits = data[1]
            x1, x2, x3 = data[2], data[3], data[4]
            self.status["filament"][0] = bool(x1)
            self.status["filament"][1] = bool(x2)
            self.status["filament"][2] = bool(x3)
            self._filament_valid = [True, True, True]

            logging.debug(f"FeederManager: <<< FILAMENT_STATUS [{hex_str}]")
            logging.debug(f"    sensor_bits=0x{all_bits:02X}")
            logging.debug(
                f"    X1(dryer)={x1} ({'present' if x1 else 'missing'})"
            )
            logging.debug(
                f"    X2(toolhead 1)={x2} ({'present' if x2 else 'missing'})"
            )
            logging.debug(
                f"    X3(toolhead 2)={x3} ({'present' if x3 else 'missing'})"
            )
            self._update_head2_runout_pause_monitor()
            self._notify_status_update()

        elif code == RSP_PRESSURE and len(data) >= 6:
            # 气压值 [0x51, 有效标志, ADC高, ADC低, 气压高, 气压低]
            valid = data[1]
            adc_value = (data[2] << 8) | data[3]
            raw_pressure = (data[4] << 8) | data[5]
            self.status["pressure_valid"] = bool(valid)
            self.status["pressure"] = raw_pressure // 10  # kPa
            pressure_mpa = self.status["pressure"] / 1000.0

            logging.debug(f"FeederManager: <<< PRESSURE [{hex_str}]")
            logging.debug(f"    valid_flag={valid} ({'valid' if valid else 'invalid'})")
            logging.debug(f"    adc_raw={adc_value}")
            logging.debug(f"    pressure_raw={raw_pressure} (unit: kPa x 10)")
            logging.debug(
                f"    pressure={self.status['pressure']} kPa = {pressure_mpa:.3f} MPa"
            )
            if pressure_mpa < 0.4:
                logging.warning(
                    "FeederManager: Pressure too low, minimum required: 0.4 MPa"
                )
            self._notify_status_update()

        elif code == RSP_ULTRASONIC and len(data) >= 8:
            # 超声波/余量 [0x61, 有效, 料斗距离高低, 干燥箱距离高低, 料斗%, 干燥箱%]
            valid = data[1]
            hopper_dist = (data[2] << 8) | data[3]
            dryer_dist = (data[4] << 8) | data[5]
            hopper_level = data[6]
            dryer_level = data[7]

            self.status["ultrasonic_valid"] = [bool(valid & 0x01), bool(valid & 0x02)]
            self.status["ultrasonic_distance"] = [hopper_dist, dryer_dist]
            self.status["ultrasonic"] = [
                hopper_level if hopper_level != 0xFF else 0,
                dryer_level if dryer_level != 0xFF else 0
            ]

            logging.debug(f"FeederManager: <<< ULTRASONIC [{hex_str}]")
            logging.debug(
                f"    valid_mask=0x{valid:02X}: "
                f"hopper={'valid' if valid & 1 else 'invalid'}, "
                f"dryer={'valid' if valid & 2 else 'invalid'}"
            )
            logging.debug(
                f"    hopper: distance={hopper_dist}mm, "
                f"level={hopper_level if hopper_level != 0xFF else 'invalid'}%"
            )
            logging.debug(
                f"    dryer: distance={dryer_dist}mm, "
                f"level={dryer_level if dryer_level != 0xFF else 'invalid'}%"
            )
            self._notify_status_update()

        elif code == NOTIFY_FILAMENT_RUNOUT and len(data) >= 5:
            # 耗材缺失 [0x1A, 有效, 通道, 挤出机ID, 状态, 0, 0, 0]
            channel = data[2]
            extruder = data[3]
            status = data[4]
            if channel < 3:
                self.status["filament"][channel] = False
                self._filament_valid[channel] = True
            channel_names = ["X1(dryer)", "X2(toolhead 1)", "X3(toolhead 2)"]
            logging.warning(f"FeederManager: <<< FILAMENT_RUNOUT [{hex_str}]")
            logging.warning(
                f"    channel={channel} "
                f"({channel_names[channel] if channel < 3 else 'unknown'})"
            )
            logging.warning(f"    extruder_id={extruder}, status={status}")

            if channel == HEAD2_RUNOUT_CHANNEL:
                self._update_head2_runout_pause_monitor()
            self._notify_status_update()

        elif code == NOTIFY_LOW_MATERIAL and len(data) >= 3:
            # 低材料警告 [0x1B, 容器ID, 百分比, 0, 0, 0, 0, 0]
            container = data[1]
            percent = data[2]
            container_names = ["hopper", "dryer"]
            logging.warning(f"FeederManager: <<< LOW_MATERIAL [{hex_str}]")
            logging.warning(
                f"    container={container} "
                f"({container_names[container] if container < 2 else 'unknown'})"
            )
            logging.warning(f"    level={percent}%")

        elif code == NOTIFY_PRESSURE_FAULT and len(data) >= 2:
            # 气压故障 [0x1C, 故障码, 超时计数, 0, 0, 0, 0, 0]
            fault_code = data[1] if len(data) > 1 else 0
            timeout_count = data[2] if len(data) > 2 else 0
            fault_names = {0: "pressure timeout", 1: "compressor error"}
            logging.error(f"FeederManager: <<< PRESSURE_FAULT [{hex_str}]")
            logging.error(
                f"    fault_code={fault_code} "
                f"({fault_names.get(fault_code, 'unknown')})"
            )
            logging.error(f"    timeout_count={timeout_count}")

        elif code == NOTIFY_FEED_FAILED and len(data) >= 3:
            # 送料失败 [0x1D, 来源ID, 失败计数, 0, 0, 0, 0, 0]
            source = data[1]
            count = data[2]
            source_names = {
                0: "intermediate tube -> toolhead 1",
                1: "dryer -> intermediate tube",
                2: "hopper -> dryer",
            }
            logging.error(f"FeederManager: <<< FEED_FAILED [{hex_str}]")
            logging.error(
                f"    source={source} ({source_names.get(source, 'unknown')})"
            )
            logging.error(f"    failure_count={count}")

        else:
            logging.debug(f"FeederManager: <<< UNKNOWN [0x{code:02X}] [{hex_str}]")

    def _heartbeat_thread(self) -> None:
        """心跳线程"""
        logging.debug("FeederManager: Heartbeat thread started")
        while self.running:
            try:
                time.sleep(5)
                if self.bus:
                    data = bytes([CMD_HEARTBEAT, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00])
                    self._send_can_message(CAN_ID_COMMAND, data)

                # 检查超时
                if time.time() - self.last_heartbeat > 10 and self.connected:
                    logging.warning("FeederManager: Heartbeat timeout")
                    self.connected = False
                    self.status["connected"] = False

            except Exception as e:
                logging.error(f"FeederManager: Heartbeat error: {e}")

        logging.debug("FeederManager: Heartbeat thread stopped")

    def _notify_status_update(self) -> None:
        """发送状态更新通知给所有订阅者"""
        try:
            # 发送 notify_feeder_status_changed 通知
            self.server.send_event("feeder_manager:feeder_status_changed", self.status.copy())
            logging.debug(f"FeederManager: Status notification sent")
        except Exception as e:
            logging.error(f"FeederManager: Failed to send notification: {e}")

    # ============ API Handlers ============

    async def _handle_status_request(self, web_request) -> dict:
        return {"status": self.status}

    async def _handle_command_request(self, web_request) -> dict:
        data = web_request.get("data", [])

        if not self.bus:
            if self._can_conflict_owners:
                raise self.server.error(
                    f"CAN interface {self.can_interface} conflicts with Klipper "
                    f"({', '.join(self._can_conflict_owners)})",
                    503,
                )
            raise self.server.error("CAN bus not connected", 503)

        if not data:
            raise self.server.error("No command data", 400)

        self._send_can_message(CAN_ID_COMMAND, bytes(data))
        await asyncio.sleep(0.1)

        return {"result": "ok", "status": self.status}


def load_component(config) -> FeederManager:
    return FeederManager(config)
