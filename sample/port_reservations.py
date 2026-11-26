"""IPv4 TCP 端口预留与 TCP 样例子进程的交接式启动。

设计要点
--------
1. **预留阶段只 bind，不 listen**：预留 socket 占住端口，但不会接受连接。
   因此 ``connect`` 会得到 ``ECONNREFUSED``，也避免提前把样例暴露出去。
2. **交接不重新 bind**：启动时把预留 socket 的 FD 通过 ``pass_fds`` 交给样例
   子进程，子进程对**同一个 socket** 调用 ``listen``。端口从头到尾只被这一份
   socket 占用，不存在"父进程释放后子进程再抢"的窗口。
3. **就绪确认走管道**：子进程 listen 成功后，向父进程的只写管道写入
   ``{"reservation_id": ..., "pid": ..., ...}``；父进程校验编号、PID、端口，
   且必须在预留到期（monotonic deadline）之前收到，才算接手成功。
4. **一次启动机会**：预留编号一旦被用于启动（``launched=True``），无论成功、
   超时还是失败，都不能再次启动。
5. **失败清理完成才返回**：到期未接手 / 子进程提前退出 / 就绪消息不合法时，
   作废编号、关闭预留 socket、终止并回收子进程（必要时 SIGKILL），完成后再抛错。
6. **迟到的就绪消息无效**：``report_readiness`` 只接受仍处于 ``launching``、
   未过期、未开始清理的预留；终态记录一律拒绝。旧编号不会因为迟到消息复活，
   也不会影响之后复用同一端口的编号。
"""

from __future__ import annotations

import json
import os
import select
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

DEFAULT_SAMPLE_SCRIPT = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "tcp_sample.py"
)

# 预留编号的生命周期状态
RESERVED = "reserved"        # 已 bind，等待启动
LAUNCHING = "launching"      # 已拉起子进程，等待在到期前收到就绪确认
ACTIVE = "active"            # 子进程已 listen 并确认接手，端口归样例
FINISHED = "finished"        # 样例正常退出，端口已释放
EXPIRED = "expired"          # 到期未完成交接，已作废并清理
FAILED = "failed"            # 启动失败，已作废并清理
CANCELLED = "cancelled"      # 主动取消，已作废并清理

TERMINAL_STATES = {FINISHED, EXPIRED, FAILED, CANCELLED}


class ReservationError(Exception):
    """预留/启动流程的业务错误，``status_code`` 供 HTTP 层映射。"""

    status_code = 500
    code = "reservation_error"

    def __init__(self, detail: str, *, code: Optional[str] = None) -> None:
        super().__init__(detail)
        self.detail = detail
        if code is not None:
            self.code = code


class PortConflictError(ReservationError):
    status_code = 409
    code = "port_conflict"


class ReservationNotFoundError(ReservationError):
    status_code = 404
    code = "reservation_not_found"


class ReservationStateError(ReservationError):
    """编号状态不允许当前操作（如重复启动）。"""

    status_code = 409
    code = "reservation_state_conflict"


class ReservationExpiredError(ReservationError):
    status_code = 410
    code = "reservation_expired"


class LaunchTimeoutError(ReservationError):
    status_code = 504
    code = "launch_timeout"


class LaunchFailedError(ReservationError):
    status_code = 502
    code = "launch_failed"


@dataclass
class Reservation:
    """一条端口预留记录（含运行期资源，不直接序列化）。"""

    id: str
    port: int
    bind_address: str
    ttl_seconds: float
    created_at: datetime
    expires_at: datetime
    deadline_monotonic: float
    state: str = RESERVED
    sock: Optional[socket.socket] = None
    launched: bool = False
    process: Optional[subprocess.Popen] = None
    pid: Optional[int] = None
    ready: Optional[dict] = None
    error: Optional[str] = None
    exit_code: Optional[int] = None
    handed_over_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    settled_at_monotonic: Optional[float] = None  # 进入终态的时刻，用于回收注册表
    cleanup_started: bool = False
    cleanup_done: threading.Event = field(default_factory=threading.Event)

    @property
    def valid(self) -> bool:
        return self.state in (RESERVED, LAUNCHING, ACTIVE)


def _iso_utc(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


class ReservationManager:
    """预留编号注册表 + 到期巡检 + 子进程生命周期管理。

    Parameters
    ----------
    sample_script:
        样例子进程脚本；测试可替换为不确认就绪的假实现。
    sweep_interval:
        后台巡检间隔（检查到期、回收已退出子进程）。
    terminate_timeout:
        SIGTERM 后等待退出的秒数，超时改用 SIGKILL。
    start_sweeper:
        是否在构造后立即启动后台线程（测试也可显式 ``start()``）。
    """

    def __init__(
        self,
        sample_script: str = DEFAULT_SAMPLE_SCRIPT,
        *,
        sweep_interval: float = 0.05,
        terminate_timeout: float = 2.0,
        retention_seconds: float = 3600.0,
        start_sweeper: bool = False,
    ) -> None:
        self.sample_script = sample_script
        self.sweep_interval = sweep_interval
        self.terminate_timeout = terminate_timeout
        # 终态记录保留时长：便于客户端查最后的失败原因，之后清理注册表。
        self.retention_seconds = retention_seconds
        self._lock = threading.RLock()
        self._reservations: Dict[str, Reservation] = {}
        self._stop = threading.Event()
        self._sweeper: Optional[threading.Thread] = None
        if start_sweeper:
            self.start()

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #
    def start(self) -> None:
        with self._lock:
            if self._sweeper is not None and self._sweeper.is_alive():
                return
            self._stop.clear()
            self._sweeper = threading.Thread(
                target=self._sweeper_loop, name="reservation-sweeper", daemon=True
            )
            self._sweeper.start()

    def shutdown(self) -> None:
        """停止巡检线程，并清理所有仍占用资源的预留（服务退出时调用）。"""
        self._stop.set()
        with self._lock:
            records = list(self._reservations.values())
            sweeper = self._sweeper
            self._sweeper = None
        for res in records:
            if res.state in (RESERVED, LAUNCHING, ACTIVE):
                self._ensure_cleanup(res, CANCELLED, "service shutting down")
        if sweeper is not None and sweeper is not threading.current_thread():
            sweeper.join(timeout=self.terminate_timeout + 5)

    # ------------------------------------------------------------------ #
    # 对外操作
    # ------------------------------------------------------------------ #
    def reserve(
        self, port: int, ttl_seconds: float, bind_address: str = "0.0.0.0"
    ) -> Reservation:
        """绑定端口（不 listen），返回预留编号与到期时间。

        已登记且仍有效的同端口预留、以及外部监听进程都会导致 409。
        """
        if not 1 <= int(port) <= 65535:
            raise ReservationError(f"invalid IPv4 TCP port: {port}", code="invalid_port")
        if ttl_seconds <= 0:
            raise ReservationError(
                f"ttl_seconds must be positive: {ttl_seconds}", code="invalid_ttl"
            )

        with self._lock:
            # 本服务内的两条预留可以同时 bind 同一端口（都带 SO_REUSEADDR 且
            # 未 listen），所以必须先在注册表里判重。地址重叠（通配 0.0.0.0
            # 与任一具体地址）也视为冲突，避免漏判。
            for other in self._reservations.values():
                if other.port != int(port) or other.state not in (
                    RESERVED,
                    LAUNCHING,
                    ACTIVE,
                ):
                    continue
                same_address = other.bind_address == bind_address
                wildcard = "0.0.0.0" in (other.bind_address, bind_address)
                if same_address or wildcard:
                    raise PortConflictError(
                        f"port {port} is already held by reservation {other.id} "
                        f"(bind {other.bind_address})"
                    )

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind((bind_address, int(port)))
            except OSError as exc:
                sock.close()
                if exc.errno == 98:  # EADDRINUSE
                    raise PortConflictError(
                        f"port {port} is already in use on {bind_address}: "
                        f"{exc.strerror or exc}"
                    ) from exc
                if exc.errno == 13:  # EACCES：特权端口等权限问题
                    raise ReservationError(
                        f"not permitted to bind {bind_address}:{port}: "
                        f"{exc.strerror or exc}",
                        code="bind_forbidden",
                    ) from exc
                if exc.errno == 99:  # EADDRNOTAVAIL
                    raise ReservationError(
                        f"address {bind_address} is not local: {exc.strerror or exc}",
                        code="invalid_bind_address",
                    ) from exc
                raise ReservationError(
                    f"failed to bind port {port}: {exc}", code="bind_failed"
                ) from exc

            now_wall = datetime.now(timezone.utc)
            res = Reservation(
                id=uuid.uuid4().hex,
                port=int(port),
                bind_address=bind_address,
                ttl_seconds=float(ttl_seconds),
                created_at=now_wall,
                expires_at=now_wall + timedelta(seconds=float(ttl_seconds)),
                deadline_monotonic=time.monotonic() + float(ttl_seconds),
                sock=sock,
            )
            self._reservations[res.id] = res
            return res

    def launch(self, reservation_id: str) -> Reservation:
        """凭编号启动样例子进程，并同步等待其在到期前确认接手。

        返回时状态为 ``active``；任何失败路径都会先完成清理再抛异常。
        """
        read_fd: Optional[int] = None
        with self._lock:
            res = self._reservations.get(reservation_id)
            if res is None:
                raise ReservationNotFoundError(
                    f"reservation {reservation_id} not found"
                )
            if res.launched:
                raise ReservationStateError(
                    f"reservation {reservation_id} has already been launched "
                    "(at most one launch per reservation)"
                )
            if res.state != RESERVED:
                raise ReservationExpiredError(
                    f"reservation {reservation_id} is not launchable "
                    f"(state={res.state}, error={res.error})"
                )

            # 从这里开始，无论成功失败都消耗掉这次启动机会。
            res.launched = True

            if time.monotonic() >= res.deadline_monotonic:
                expired_before_spawn = True
                spawn_error: Optional[BaseException] = None
            else:
                expired_before_spawn = False
                res.state = LAUNCHING
                read_fd, write_fd = os.pipe()
                try:
                    command = [
                        sys.executable,
                        "-u",
                        self.sample_script,
                        "--fd",
                        str(res.sock.fileno()),
                        "--ready-fd",
                        str(write_fd),
                        "--reservation-id",
                        res.id,
                        "--port",
                        str(res.port),
                    ]
                    proc = subprocess.Popen(
                        command,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        pass_fds=(res.sock.fileno(), write_fd),
                        start_new_session=True,
                        close_fds=True,
                    )
                except BaseException as exc:  # noqa: BLE001 - 统一转成清理路径
                    os.close(read_fd)
                    os.close(write_fd)
                    read_fd = None
                    spawn_error = exc
                else:
                    spawn_error = None
                    res.process = proc
                    res.pid = proc.pid
                finally:
                    if spawn_error is None:
                        # 父进程必须关掉写端，否则读端永远等不到 EOF。
                        os.close(write_fd)

        if expired_before_spawn:
            self._ensure_cleanup(
                res, EXPIRED, "reservation expired before launch"
            )
            raise ReservationExpiredError(
                f"reservation {reservation_id} expired before launch; "
                "id invalidated and port released"
            )

        if spawn_error is not None:
            self._ensure_cleanup(
                res, FAILED, f"failed to spawn sample process: {spawn_error}"
            )
            raise LaunchFailedError(
                f"failed to start sample for reservation {reservation_id}: "
                f"{spawn_error}; cleanup completed"
            )

        assert read_fd is not None
        try:
            payload, read_error = self._read_ready_message(
                read_fd, res.deadline_monotonic
            )
        finally:
            os.close(read_fd)

        if payload is not None and self.report_readiness(payload):
            return res

        # 走到这里说明没有成功接手。先把清理彻底做完，再返回错误。
        if payload is None:
            if read_error == "timeout":
                self._ensure_cleanup(
                    res,
                    EXPIRED,
                    "sample did not confirm readiness before reservation expiry",
                )
                raise LaunchTimeoutError(
                    f"reservation {reservation_id} expired before the sample "
                    "confirmed handover; id invalidated, process reaped and "
                    "port released"
                )
            if read_error == "eof":
                reason = "sample process exited before confirming readiness"
            else:
                reason = f"invalid readiness message from sample: {read_error}"
        elif payload.get("error"):
            reason = f"sample failed before readiness: {payload['error']}"
        elif time.monotonic() >= res.deadline_monotonic:
            # 迟到的确认：一律作废，旧编号不得因此重新生效。
            self._ensure_cleanup(
                res,
                EXPIRED,
                "readiness confirmation arrived after reservation expiry",
            )
            raise LaunchTimeoutError(
                f"reservation {reservation_id} expired before the sample "
                "confirmed handover; id invalidated, process reaped and "
                "port released"
            )
        else:
            reason = "readiness confirmation did not match this reservation"

        # 清理可能已由后台巡检线程（到期）先行完成；以其终态决定返回码，
        # 避免同一失败同时出现"记录 expired、响应 502"的不一致。
        self._ensure_cleanup(res, FAILED, reason)
        with self._lock:
            final_state = res.state
            final_error = res.error
        if final_state == EXPIRED:
            raise LaunchTimeoutError(
                f"reservation {reservation_id} expired before the sample "
                "confirmed handover; id invalidated, process reaped and "
                "port released"
            )
        if final_state == CANCELLED:
            raise ReservationStateError(
                f"reservation {reservation_id} was cancelled during launch; "
                "process reaped and port released"
            )
        raise LaunchFailedError(
            f"reservation {reservation_id} launch failed: {final_error or reason}; "
            "id invalidated, process reaped and port released"
        )

    def report_readiness(self, payload: dict) -> bool:
        """处理样例的就绪确认；只有活跃的交接尝试能成功。

        校验：编号存在、仍在 ``launching``、未开始清理、未过期、
        PID/端口与本次子进程一致。任何迟到、重复或伪造的消息返回 False，
        且不改变记录状态。
        """
        rid = payload.get("reservation_id")
        sock_to_close: Optional[socket.socket] = None
        with self._lock:
            res = self._reservations.get(str(rid)) if rid is not None else None
            if res is None:
                return False
            if res.state != LAUNCHING or res.cleanup_started:
                return False
            if time.monotonic() >= res.deadline_monotonic:
                return False
            if res.process is None or payload.get("pid") != res.process.pid:
                return False
            if payload.get("port") not in (None, res.port):
                return False
            if not payload.get("listening", True):
                return False

            res.state = ACTIVE
            res.ready = dict(payload)
            res.handed_over_at = datetime.now(timezone.utc)
            # 交接完成：父进程不再需要自己的 FD，子进程已持有同一个 socket。
            sock_to_close = res.sock
            res.sock = None

        if sock_to_close is not None:
            try:
                sock_to_close.close()
            except OSError:
                pass
        return True

    def get(self, reservation_id: str) -> Reservation:
        with self._lock:
            res = self._reservations.get(reservation_id)
            if res is None:
                raise ReservationNotFoundError(
                    f"reservation {reservation_id} not found"
                )
            return res

    def cancel(self, reservation_id: str) -> Reservation:
        with self._lock:
            res = self._reservations.get(reservation_id)
            if res is None:
                raise ReservationNotFoundError(
                    f"reservation {reservation_id} not found"
                )
        if res.state in (RESERVED, LAUNCHING, ACTIVE):
            self._ensure_cleanup(res, CANCELLED, "cancelled by client")
        return res

    def list(self) -> List[Reservation]:
        with self._lock:
            return list(self._reservations.values())

    def to_dict(self, res: Reservation) -> dict:
        with self._lock:
            remaining = None
            if res.state in (RESERVED, LAUNCHING):
                remaining = max(0.0, res.deadline_monotonic - time.monotonic())
            data = {
                "reservation_id": res.id,
                "port": res.port,
                "bind_address": res.bind_address,
                "state": res.state,
                "valid": res.valid,
                "ttl_seconds": res.ttl_seconds,
                "created_at": _iso_utc(res.created_at),
                "expires_at": _iso_utc(res.expires_at),
                "remaining_seconds": (
                    round(remaining, 3) if remaining is not None else None
                ),
                "launched": res.launched,
                "pid": res.pid,
                "ready": dict(res.ready) if res.ready else None,
                "handed_over_at": (
                    _iso_utc(res.handed_over_at) if res.handed_over_at else None
                ),
                "finished_at": _iso_utc(res.finished_at) if res.finished_at else None,
                "exit_code": res.exit_code,
                "error": res.error,
                "sample_protocol": (
                    "server sends the reservation id as one newline-terminated "
                    "line, then waits for the client to disconnect"
                ),
            }
            return data

    # ------------------------------------------------------------------ #
    # 内部实现
    # ------------------------------------------------------------------ #
    def _read_ready_message(
        self, read_fd: int, deadline_monotonic: float
    ) -> Tuple[Optional[dict], Optional[str]]:
        """在到期前从管道读取一行 JSON 就绪消息。

        返回 ``(payload, None)``、``(None, "timeout")``、``(None, "eof")``
        或 ``(None, "malformed ...")``。
        """
        buffer = b""
        while True:
            remaining = deadline_monotonic - time.monotonic()
            if remaining <= 0:
                return None, "timeout"
            readable, _, _ = select.select([read_fd], [], [], remaining)
            if not readable:
                return None, "timeout"
            chunk = os.read(read_fd, 4096)
            if not chunk:
                return None, "eof"
            buffer += chunk
            if b"\n" not in buffer:
                continue
            line = buffer.split(b"\n", 1)[0]
            try:
                payload = json.loads(line.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return None, f"malformed JSON ({exc})"
            if not isinstance(payload, dict):
                return None, "readiness payload is not a JSON object"
            return payload, None

    def _ensure_cleanup(self, res: Reservation, state: str, reason: str) -> None:
        """把预留作废并释放资源；并发调用方等待第一个清理者完成。

        返回时保证：预留 socket 已关闭、子进程已被回收（或已确认不存在）。
        """
        with self._lock:
            if res.cleanup_done.is_set():
                return
            owner = not res.cleanup_started
            if owner:
                res.cleanup_started = True
                res.state = state
                if state in TERMINAL_STATES:
                    res.settled_at_monotonic = time.monotonic()
                if res.error is None:
                    res.error = reason
                sock = res.sock
                res.sock = None
                proc = res.process
            else:
                sock = None
                proc = None

        if not owner:
            # 等到清理者完成释放资源再返回；上界远大于 SIGTERM+SIGKILL 的总等待，
            # 仅用于防止清理线程异常退出导致永久阻塞。
            res.cleanup_done.wait(timeout=self.terminate_timeout + 30)
            return

        try:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
            if proc is not None:
                self._terminate_and_reap(proc)
        finally:
            with self._lock:
                if proc is not None:
                    res.exit_code = proc.returncode
                res.process = None
                if state == FINISHED:
                    res.finished_at = datetime.now(timezone.utc)
                res.cleanup_done.set()

    def _terminate_and_reap(self, proc: subprocess.Popen) -> None:
        if proc.poll() is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            except (ProcessLookupError, PermissionError):
                pass
            try:
                proc.wait(timeout=self.terminate_timeout)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
        else:
            # poll() 已回收；再调用 wait 只是确保 returncode 已知。
            try:
                proc.wait(timeout=0)
            except subprocess.TimeoutExpired:
                pass

    def _sweeper_loop(self) -> None:
        while not self._stop.wait(self.sweep_interval):
            try:
                self._sweep_once()
            except Exception:  # noqa: BLE001 - 巡检线程不能因单条记录异常退出
                pass

    def _sweep_once(self) -> None:
        now = time.monotonic()
        with self._lock:
            expired = [
                res
                for res in self._reservations.values()
                if res.state in (RESERVED, LAUNCHING)
                and now >= res.deadline_monotonic
            ]
            active = [
                res
                for res in self._reservations.values()
                if res.state == ACTIVE and res.process is not None
            ]

        for res in expired:
            self._ensure_cleanup(
                res,
                EXPIRED,
                "reservation expired before the sample confirmed handover",
            )

        for res in active:
            proc = res.process
            if proc is None:
                continue
            returncode = proc.poll()
            if returncode is None:
                continue
            with self._lock:
                if res.state == ACTIVE and res.process is proc:
                    res.process = None
                    res.exit_code = returncode
                    res.state = FINISHED
                    res.finished_at = datetime.now(timezone.utc)
                    res.settled_at_monotonic = time.monotonic()
                    res.cleanup_done.set()

        # 回收超过保留时长的终态记录，避免注册表无界增长。
        cutoff = time.monotonic() - self.retention_seconds
        with self._lock:
            stale_ids = [
                rid
                for rid, res in self._reservations.items()
                if res.state in TERMINAL_STATES
                and res.cleanup_done.is_set()
                and res.settled_at_monotonic is not None
                and res.settled_at_monotonic < cutoff
            ]
            for rid in stale_ids:
                del self._reservations[rid]
