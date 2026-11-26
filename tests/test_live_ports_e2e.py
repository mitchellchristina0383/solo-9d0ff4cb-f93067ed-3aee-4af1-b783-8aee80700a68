"""端口预留 + 启动交接的真实服务端到端测试。

拉起真实 uvicorn（sample 服务），通过 HTTP 操作预留/启动，再用真实 TCP
客户端验证样例行为。不依赖 Docker。

覆盖：
- /docs 可见的预留与启动端点；
- 端口争用（外部监听进程 / 已有有效预留）→ 409；
- 成功交接：样例只服务一条连接、回传预留编号、断开后退出并释放端口；
- 启动超时：504，编号作废、进程回收、端口释放；
- 端口重新预留：上一轮结束后可再次预留同一端口。

运行：pytest tests/test_live_ports_e2e.py -m live
"""

from __future__ import annotations

import contextlib
import os
import socket
import subprocess
import sys
import time

import httpx
import pytest

pytestmark = pytest.mark.live

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_healthy(url: str, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            if httpx.get(url, timeout=2).status_code == 200:
                return
        except httpx.HTTPError as exc:
            last = exc
        time.sleep(0.2)
    raise RuntimeError(f"service never healthy: {url}: {last}")


def _read_line(conn: socket.socket) -> str:
    buf = b""
    while b"\n" not in buf:
        chunk = conn.recv(1024)
        if not chunk:
            break
        buf += chunk
    return buf.decode().strip()


def _wait_reservation(
    base: str, rid: str, state: str, timeout: float = 10.0
) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        body = httpx.get(f"{base}/ports/reservations/{rid}", timeout=5).json()
        if body["state"] == state:
            return body
        time.sleep(0.05)
    raise AssertionError(f"reservation {rid} never reached {state}: {body}")


def _port_is_free(port: int) -> bool:
    s = socket.socket()  # 不设 SO_REUSEADDR，才能探测到未 listen 的预留 socket
    try:
        s.bind(("0.0.0.0", port))
        return True
    except OSError:
        return False
    finally:
        s.close()


_SILENT_SAMPLE = """
import time
time.sleep(3600)
"""


@pytest.fixture()
def silent_sample_script(tmp_path):
    """一个永不确认就绪的假样例（继承 FD 后只睡眠）。"""
    path = tmp_path / "silent_sample.py"
    path.write_text(_SILENT_SAMPLE, encoding="utf-8")
    return str(path)


@contextlib.contextmanager
def _running_sample(script: str | None = None):
    port = _free_port()
    closer_port = _free_port()
    env = dict(os.environ)
    env["CLOSER_PORT"] = str(closer_port)
    env["PYTHONPATH"] = ROOT
    env["SAMPLE_STATE_DIR"] = f"/tmp/sample-state-e2e-{port}"
    if script is not None:
        env["SAMPLE_SCRIPT"] = script
    proc = subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn", "sample_app:app",
            "--app-dir", os.path.join(ROOT, "sample"),
            "--host", "127.0.0.1", "--port", str(port),
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    base = f"http://127.0.0.1:{port}"
    try:
        _wait_healthy(f"{base}/health")
        yield base
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.fixture()
def sample_base():
    with _running_sample() as base:
        yield base


def test_docs_expose_reservation_endpoints(sample_base):
    schema = httpx.get(f"{sample_base}/openapi.json", timeout=5).json()
    paths = schema["paths"]
    assert "post" in paths["/ports/reservations"]
    assert "post" in paths["/ports/reservations/{reservation_id}/launch"]
    assert "get" in paths["/ports/reservations/{reservation_id}"]
    assert "delete" in paths["/ports/reservations/{reservation_id}"]


def test_live_reserve_launch_serve_once_and_release(sample_base):
    port = _free_port()
    resp = httpx.post(
        f"{sample_base}/ports/reservations",
        json={"port": port, "ttl_seconds": 30},
        timeout=10,
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    rid = body["reservation_id"]
    assert body["state"] == "reserved"
    assert body["expires_at"].endswith("Z")
    # 预留只 bind：端口被占住但不可连接
    assert _port_is_free(port) is False
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", port), timeout=1)

    launched = httpx.post(
        f"{sample_base}/ports/reservations/{rid}/launch", timeout=15
    )
    assert launched.status_code == 200, launched.text
    assert launched.json()["state"] == "active"
    pid = launched.json()["pid"]
    assert pid > 0

    # 样例只服务一条连接，回传预留编号
    conn = socket.create_connection(("127.0.0.1", port), timeout=5)
    try:
        assert _read_line(conn) == rid
        # 监听 socket 已关闭，第二条连接被拒绝
        with pytest.raises(OSError):
            socket.create_connection(("127.0.0.1", port), timeout=2)
    finally:
        conn.close()

    finished = _wait_reservation(sample_base, rid, "finished", timeout=10)
    assert finished["exit_code"] == 0
    assert _port_is_free(port) is True

    # 端口重新预留并再次交接
    again = httpx.post(
        f"{sample_base}/ports/reservations",
        json={"port": port, "ttl_seconds": 30},
        timeout=10,
    )
    assert again.status_code == 201, again.text
    rid2 = again.json()["reservation_id"]
    assert rid2 != rid
    launched2 = httpx.post(
        f"{sample_base}/ports/reservations/{rid2}/launch", timeout=15
    )
    assert launched2.status_code == 200, launched2.text
    conn2 = socket.create_connection(("127.0.0.1", port), timeout=5)
    try:
        assert _read_line(conn2) == rid2
    finally:
        conn2.close()
    _wait_reservation(sample_base, rid2, "finished", timeout=10)


def test_live_port_conflict_with_listener(sample_base):
    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("0.0.0.0", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    try:
        resp = httpx.post(
            f"{sample_base}/ports/reservations",
            json={"port": port, "ttl_seconds": 30},
            timeout=10,
        )
        assert resp.status_code == 409, resp.text
        assert resp.json()["detail"]["code"] == "port_conflict"
    finally:
        listener.close()


def test_live_reservation_conflict_and_single_launch(sample_base):
    port = _free_port()
    first = httpx.post(
        f"{sample_base}/ports/reservations",
        json={"port": port, "ttl_seconds": 30},
        timeout=10,
    )
    assert first.status_code == 201
    rid = first.json()["reservation_id"]

    second = httpx.post(
        f"{sample_base}/ports/reservations",
        json={"port": port, "ttl_seconds": 30},
        timeout=10,
    )
    assert second.status_code == 409

    assert httpx.post(
        f"{sample_base}/ports/reservations/{rid}/launch", timeout=15
    ).status_code == 200
    # 同一编号至多启动一次
    repeat = httpx.post(
        f"{sample_base}/ports/reservations/{rid}/launch", timeout=15
    )
    assert repeat.status_code == 409
    assert repeat.json()["detail"]["code"] == "reservation_state_conflict"

    # 清理：作废并释放
    httpx.delete(f"{sample_base}/ports/reservations/{rid}", timeout=10)
    _wait_reservation(sample_base, rid, "cancelled", timeout=10)
    assert _port_is_free(port) is True


def test_live_launch_timeout_frees_port(silent_sample_script):
    """启动超时：504，编号作废、进程回收、端口释放（用独立服务 + 假样例）。"""
    with _running_sample(silent_sample_script) as base:
        port = _free_port()
        created = httpx.post(
            f"{base}/ports/reservations",
            json={"port": port, "ttl_seconds": 0.5},
            timeout=10,
        )
        assert created.status_code == 201
        rid = created.json()["reservation_id"]
        started = time.monotonic()
        resp = httpx.post(f"{base}/ports/reservations/{rid}/launch", timeout=15)
        elapsed = time.monotonic() - started
        assert resp.status_code == 504, resp.text
        assert resp.json()["detail"]["code"] == "launch_timeout"

        got = httpx.get(f"{base}/ports/reservations/{rid}", timeout=5).json()
        assert got["state"] == "expired"
        assert got["valid"] is False
        assert got["exit_code"] is not None  # 子进程已回收
        # 返回时清理已完成：端口可被重新 bind
        assert _port_is_free(port) is True
        assert elapsed < 10, elapsed

        # 端口重新预留成功
        again = httpx.post(
            f"{base}/ports/reservations",
            json={"port": port, "ttl_seconds": 30},
            timeout=10,
        )
        assert again.status_code == 201, again.text
        httpx.delete(
            f"{base}/ports/reservations/{again.json()['reservation_id']}",
            timeout=10,
        )
