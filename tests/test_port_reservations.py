"""端口预留 + 交接式启动的单元 / API 测试。

不依赖 Docker：直接对 ``ReservationManager`` 和 sample 的 FastAPI 应用断言，
覆盖端口争用、启动超时、重新预留、迟到就绪消息与"只服务一条连接"。
"""

from __future__ import annotations

import os
import socket
import sys
import textwrap
import threading
import time

import pytest
from fastapi.testclient import TestClient

SAMPLE_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sample"
)
if SAMPLE_DIR not in sys.path:
    sys.path.insert(0, SAMPLE_DIR)

import port_reservations as pr  # noqa: E402
import sample_app  # noqa: E402


# --------------------------------------------------------------------------- #
# 辅助
# --------------------------------------------------------------------------- #
def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _tcp_connect(port: int, host: str = "127.0.0.1") -> socket.socket:
    return socket.create_connection((host, port), timeout=5)


def _read_line(sock: socket.socket) -> str:
    buf = b""
    while b"\n" not in buf:
        chunk = sock.recv(1024)
        if not chunk:
            break
        buf += chunk
    return buf.decode().strip()


def _port_is_free(port: int, host: str = "0.0.0.0") -> bool:
    """端口是否完全空闲。

    刻意**不**设置 SO_REUSEADDR：本服务自己的预留 socket 带 SO_REUSEADDR
    且未 listen，带 reuse 的探测 bind 会与之共存，测不出占用。
    """
    s = socket.socket()
    try:
        s.bind((host, port))
        return True
    except OSError:
        return False
    finally:
        s.close()


def _wait_state(
    manager: pr.ReservationManager, rid: str, state: str, timeout: float = 5.0
) -> pr.Reservation:
    deadline = time.time() + timeout
    while time.time() < deadline:
        res = manager.get(rid)
        if res.state == state:
            return res
        time.sleep(0.02)
    raise AssertionError(f"reservation {rid} never reached {state}")


class SilentSample:
    """假样例：继承 FD 但既不 listen 也不确认就绪，用于制造启动超时。"""

    SCRIPT = textwrap.dedent(
        """
        import signal, sys, time
        # 什么都不做，等父进程清理
        ready = sys.argv.index("--ready-fd")
        fd = int(sys.argv[ready + 1])
        try:
            time.sleep(3600)
        finally:
            pass
        """
    )

    @classmethod
    def write(cls, directory: str) -> str:
        path = os.path.join(directory, "silent_sample.py")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(cls.SCRIPT)
        return path


class CrashingSample:
    """假样例：立即以非零码退出，不写就绪消息。"""

    SCRIPT = textwrap.dedent(
        """
        import sys
        sys.exit(7)
        """
    )

    @classmethod
    def write(cls, directory: str) -> str:
        path = os.path.join(directory, "crashing_sample.py")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(cls.SCRIPT)
        return path


@pytest.fixture()
def manager(tmp_path):
    mgr = pr.ReservationManager(sweep_interval=0.02, terminate_timeout=1.0)
    mgr.start()
    try:
        yield mgr
    finally:
        mgr.shutdown()


@pytest.fixture()
def client(monkeypatch):
    # closer 用临时端口，避免多次 lifespan 与固定 9000 冲突
    monkeypatch.setattr(sample_app, "CLOSER_PORT", 0)
    # 直接复用 sample_app 的路由与 lifespan（含 closer 与预留巡检线程）
    with TestClient(sample_app.app) as c:
        yield c


# --------------------------------------------------------------------------- #
# 预留阶段
# --------------------------------------------------------------------------- #
def test_reserve_only_binds_and_does_not_accept_connections(manager):
    port = _free_port()
    res = manager.reserve(port, ttl_seconds=30)
    assert res.state == pr.RESERVED
    assert res.id
    # 预留期间端口被占住：别人不能再 bind
    assert _port_is_free(port) is False
    # 但预留只 bind 不 listen，连接会立刻被拒绝
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", port), timeout=1)
    manager.cancel(res.id)


def test_reserve_conflict_with_external_listener(manager):
    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("0.0.0.0", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    try:
        with pytest.raises(pr.PortConflictError):
            manager.reserve(port, ttl_seconds=30)
    finally:
        listener.close()


def test_reserve_conflict_between_two_reservations(manager):
    port = _free_port()
    first = manager.reserve(port, ttl_seconds=30)
    try:
        with pytest.raises(pr.PortConflictError):
            manager.reserve(port, ttl_seconds=30)
    finally:
        manager.cancel(first.id)


def test_api_conflict_returns_409(client):
    port = _free_port()
    first = client.post(
        "/ports/reservations", json={"port": port, "ttl_seconds": 30}
    )
    assert first.status_code == 201, first.text
    body = first.json()
    assert body["state"] == "reserved"
    assert body["expires_at"].endswith("Z")

    conflict = client.post(
        "/ports/reservations", json={"port": port, "ttl_seconds": 30}
    )
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["code"] == "port_conflict"

    client.delete(f"/ports/reservations/{body['reservation_id']}")


# --------------------------------------------------------------------------- #
# 成功交接
# --------------------------------------------------------------------------- #
def test_launch_hands_over_and_sample_serves_one_connection(manager):
    port = _free_port()
    res = manager.reserve(port, ttl_seconds=30)
    active = manager.launch(res.id)
    assert active.state == pr.ACTIVE
    assert active.pid is not None
    assert active.handed_over_at is not None

    conn = _tcp_connect(port)
    try:
        assert _read_line(conn) == res.id
        # 样例只服务这一条连接：监听已关闭，新连接被拒绝
        with pytest.raises(OSError):
            _tcp_connect(port)
    finally:
        conn.close()

    # 客户端断开后样例退出，端口可被重新预留
    _wait_state(manager, res.id, pr.FINISHED, timeout=5)
    assert manager.get(res.id).exit_code == 0
    assert _port_is_free(port) is True


def test_port_released_after_launch_failure_allows_reservation(manager):
    port = _free_port()
    res = manager.reserve(port, ttl_seconds=30)
    manager.launch(res.id)
    # 连接一次让样例进入服务状态，再断开
    conn = _tcp_connect(port)
    assert _read_line(conn) == res.id
    conn.close()
    _wait_state(manager, res.id, pr.FINISHED, timeout=5)

    # 端口回到空闲：可以再次预留、再次启动
    again = manager.reserve(port, ttl_seconds=30)
    assert again.id != res.id
    second = manager.launch(again.id)
    assert second.state == pr.ACTIVE
    conn2 = _tcp_connect(port)
    try:
        assert _read_line(conn2) == again.id
    finally:
        conn2.close()
    _wait_state(manager, again.id, pr.FINISHED, timeout=5)


# --------------------------------------------------------------------------- #
# 启动超时 / 失败
# --------------------------------------------------------------------------- #
def test_launch_timeout_invalidates_id_and_releases_port(manager, tmp_path):
    manager.sample_script = SilentSample.write(str(tmp_path))
    port = _free_port()
    res = manager.reserve(port, ttl_seconds=0.5)
    started = time.monotonic()
    with pytest.raises(pr.LaunchTimeoutError):
        manager.launch(res.id)
    elapsed = time.monotonic() - started

    # 结束时已清理完毕：记录终态、子进程已回收、端口可重新 bind
    stored = manager.get(res.id)
    assert stored.state == pr.EXPIRED
    assert stored.valid is False
    assert stored.process is None
    assert stored.exit_code is not None
    assert elapsed < 5, elapsed
    assert _port_is_free(port) is True

    # 超时的编号不能再次启动，也不能因迟到确认而复活
    with pytest.raises(pr.ReservationStateError):
        manager.launch(res.id)
    assert (
        manager.report_readiness(
            {"reservation_id": res.id, "pid": res.pid, "listening": True}
        )
        is False
    )
    assert manager.get(res.id).state == pr.EXPIRED


def test_sweeper_expires_unlaunched_reservation(manager):
    port = _free_port()
    res = manager.reserve(port, ttl_seconds=0.2)
    _wait_state(manager, res.id, pr.EXPIRED, timeout=3)
    assert manager.get(res.id).valid is False
    assert _port_is_free(port) is True
    # 过期编号再启动：拒绝且不消耗端口
    with pytest.raises(pr.ReservationExpiredError):
        manager.launch(res.id)


def test_launch_failure_reaps_process_and_frees_port(manager, tmp_path):
    manager.sample_script = CrashingSample.write(str(tmp_path))
    port = _free_port()
    res = manager.reserve(port, ttl_seconds=30)
    with pytest.raises(pr.LaunchFailedError):
        manager.launch(res.id)

    stored = manager.get(res.id)
    assert stored.state == pr.FAILED
    assert stored.valid is False
    assert stored.process is None
    assert stored.exit_code == 7  # 子进程已回收，退出码可读
    assert _port_is_free(port) is True

    # 失败编号同样是终态：不可重试、迟到确认无效
    with pytest.raises(pr.ReservationStateError):
        manager.launch(res.id)
    assert (
        manager.report_readiness(
            {"reservation_id": res.id, "pid": stored.pid, "listening": True}
        )
        is False
    )
    # 端口可立即重新预留
    again = manager.reserve(port, ttl_seconds=30)
    assert again.id != res.id
    manager.cancel(again.id)


def test_concurrent_launch_only_one_wins(manager):
    port = _free_port()
    res = manager.reserve(port, ttl_seconds=30)
    outcomes = []

    def attempt():
        try:
            manager.launch(res.id)
            outcomes.append("ok")
        except pr.ReservationStateError:
            outcomes.append("conflict")
        except pr.ReservationError as exc:
            outcomes.append(type(exc).__name__)

    workers = [threading.Thread(target=attempt) for _ in range(4)]
    for w in workers:
        w.start()
    for w in workers:
        w.join(timeout=15)

    assert outcomes.count("ok") == 1, outcomes
    assert outcomes.count("conflict") == 3, outcomes
    manager.cancel(res.id)


def test_launch_twice_rejected(manager):
    port = _free_port()
    res = manager.reserve(port, ttl_seconds=30)
    manager.launch(res.id)
    with pytest.raises(pr.ReservationStateError):
        manager.launch(res.id)
    # 清理掉活跃样例
    manager.cancel(res.id)


def test_late_readiness_cannot_revive_old_reservation(manager, tmp_path):
    """旧编号作废后，迟到的就绪消息既不能复活它，也不影响新编号。"""
    manager.sample_script = SilentSample.write(str(tmp_path))
    port = _free_port()
    old = manager.reserve(port, ttl_seconds=0.3)
    with pytest.raises(pr.LaunchTimeoutError):
        manager.launch(old.id)
    assert manager.get(old.id).state == pr.EXPIRED

    # 模拟迟到的确认
    assert (
        manager.report_readiness(
            {"reservation_id": old.id, "pid": old.pid, "listening": True}
        )
        is False
    )
    assert manager.get(old.id).state == pr.EXPIRED

    new = manager.reserve(port, ttl_seconds=30)
    # 换回真实样例后再启动，确认端口可重新预留且交接正常
    manager.sample_script = pr.DEFAULT_SAMPLE_SCRIPT
    new_active = manager.launch(new.id)
    assert new_active.state == pr.ACTIVE
    # 旧编号的迟到消息不能把新编号顶掉
    assert (
        manager.report_readiness(
            {"reservation_id": old.id, "pid": new.pid, "listening": True}
        )
        is False
    )
    assert manager.get(new.id).state == pr.ACTIVE
    manager.cancel(new.id)


def test_launch_api_timeout_returns_504_and_frees_port(client, monkeypatch, tmp_path):
    monkeypatch.setattr(
        sample_app.reservations, "sample_script", SilentSample.write(str(tmp_path))
    )
    port = _free_port()
    created = client.post(
        "/ports/reservations", json={"port": port, "ttl_seconds": 0.5}
    )
    assert created.status_code == 201, created.text
    rid = created.json()["reservation_id"]

    resp = client.post(f"/ports/reservations/{rid}/launch")
    assert resp.status_code == 504, resp.text
    assert resp.json()["detail"]["code"] == "launch_timeout"

    got = client.get(f"/ports/reservations/{rid}").json()
    assert got["state"] == "expired"
    assert got["valid"] is False
    assert _port_is_free(port) is True


def test_launch_api_unknown_or_repeat_launch(client):
    missing = client.post("/ports/reservations/nope/launch")
    assert missing.status_code == 404

    port = _free_port()
    rid = client.post(
        "/ports/reservations", json={"port": port, "ttl_seconds": 30}
    ).json()["reservation_id"]
    assert client.post(f"/ports/reservations/{rid}/launch").status_code == 200
    repeat = client.post(f"/ports/reservations/{rid}/launch")
    assert repeat.status_code == 409
    client.delete(f"/ports/reservations/{rid}")


# --------------------------------------------------------------------------- #
# 参数与地址
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("body", [
    {"port": 0, "ttl_seconds": 30},
    {"port": 70000, "ttl_seconds": 30},
    {"port": 12345, "ttl_seconds": 0},
])
def test_api_rejects_invalid_reservation_params(client, body):
    assert client.post("/ports/reservations", json=body).status_code == 422


def test_api_rejects_non_ipv4_bind_address(client):
    resp = client.post(
        "/ports/reservations",
        json={"port": _free_port(), "ttl_seconds": 30, "bind_address": "::1"},
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["code"] == "invalid_bind_address"


def test_health_still_ok(client):
    assert client.get("/health").json()["status"] == "ok"
