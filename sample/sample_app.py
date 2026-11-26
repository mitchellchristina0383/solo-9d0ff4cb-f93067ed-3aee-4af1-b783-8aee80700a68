"""样例场景控制服务（运行在 sample 容器内，监听 8001）。

负责：
- 启动 closer 端（本地 9000）；
- 按场景拉起 holder 子进程并管理生命周期；
- 提供场景状态查询、清理，以及"巡检中退出"的 release 信号；
- IPv4 TCP 端口预留与样例子进程的交接式启动（见 /ports/reservations）。

端口预留的三个阶段：
1. ``POST /ports/reservations``：在**本容器内** bind 指定端口（不 listen），
   返回预留编号与到期时间；端口已被占用返回 409。
2. ``POST /ports/reservations/{id}/launch``：凭编号拉起样例进程，
   子进程继承同一个 socket 并 listen，在到期前通过管道确认接手；
   同一编号至多启动一次。
3. 样例只服务一条连接、回传预留编号、等客户端断开后退出并释放端口。
   到期未接手或启动失败：作废编号、回收进程、释放端口后才返回错误。
"""

from __future__ import annotations

import ipaddress
import json
import os
import signal
import subprocess
import sys
import time
from contextlib import asynccontextmanager
from typing import Dict, List, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from closer import start_closer
from port_reservations import (
    ReservationError,
    ReservationManager,
    ReservationNotFoundError,
)

STATE_DIR = os.environ.get("SAMPLE_STATE_DIR", "/tmp/sample-state")
HOLDER_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "holder.py")
CLOSER_PORT = int(os.environ.get("CLOSER_PORT", "9000"))

# 端口预留与样例子进程的注册表；lifespan 启动后台巡检线程。
# SAMPLE_SCRIPT 可替换样例子进程脚本（e2e 用它注入"不确认就绪"的假样例）。
reservations = ReservationManager(
    sample_script=os.environ.get(
        "SAMPLE_SCRIPT",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "tcp_sample.py"),
    ),
    start_sweeper=False,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    start_closer(port=CLOSER_PORT)
    os.makedirs(STATE_DIR, exist_ok=True)
    reservations.start()
    yield
    # 服务关闭时清理所有 holder 进程组，避免容器里留下孤儿
    for name in list(_processes):
        _kill(name)
    # 并回收所有仍在占用端口的预留/样例子进程
    reservations.shutdown()


app = FastAPI(
    title="CLOSE_WAIT 样例场景服务",
    version="1.1.0",
    description=(
        "CLOSE_WAIT 场景编排，以及 IPv4 TCP 端口预留 + 样例子进程启动。"
        "预留只 bind 不 listen；启动时把同一个 socket 交给子进程 listen，"
        "子进程在到期前确认接手，端口全程由本次预留独占。"
    ),
    lifespan=lifespan,
)

# 场景名 -> holder 子进程对象
_processes: Dict[str, subprocess.Popen] = {}
# 场景名 -> 最近一次 holder 写回的状态
_status_cache: Dict[str, dict] = {}


def _status_path(name: str) -> str:
    return os.path.join(STATE_DIR, f"{name}.json")


def _read_status(name: str) -> Optional[dict]:
    path = _status_path(name)
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError):
        return None


def _spawn_holder(name: str, extra_args: List[str]) -> dict:
    os.makedirs(STATE_DIR, exist_ok=True)
    # 上一轮残留先清掉，避免读到旧状态
    try:
        os.unlink(_status_path(name))
    except FileNotFoundError:
        pass

    proc = subprocess.Popen(
        [
            sys.executable,
            HOLDER_PATH,
            "--mode",
            _mode_of(name),
            "--closer-port",
            str(CLOSER_PORT),
            "--status-file",
            _status_path(name),
            *extra_args,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    _processes[name] = proc

    # holder 建连并写状态通常在几十毫秒内，最多等 5 秒
    deadline = time.time() + 5
    status = None
    while time.time() < deadline:
        status = _read_status(name)
        if status is not None:
            break
        if proc.poll() is not None:
            _processes.pop(name, None)
            raise HTTPException(500, f"holder process exited early (rc={proc.returncode})")
        time.sleep(0.1)
    if status is None:
        raise HTTPException(504, "holder did not report status in time")
    _status_cache[name] = status
    return {"scenario": name, **status, "alive": proc.poll() is None}


def _mode_of(scenario: str) -> str:
    return {
        "shared-close-wait": "shared",
        "exit-during-inspection": "exiting",
    }[scenario]


def _kill(name: str) -> None:
    proc = _processes.pop(name, None)
    if proc is None:
        return
    if proc.poll() is None:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
    _status_cache.pop(name, None)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/scenarios/shared-close-wait")
def create_shared(children: int = 2, duration: float = 120.0) -> dict:
    _kill("shared-close-wait")
    return _spawn_holder(
        "shared-close-wait",
        ["--children", str(children), "--duration", str(duration)],
    )


@app.post("/scenarios/exit-during-inspection/setup")
def setup_exit() -> dict:
    _kill("exit-during-inspection")
    return _spawn_holder("exit-during-inspection", [])


@app.post("/scenarios/exit-during-inspection/release")
def release_exit() -> dict:
    proc = _processes.get("exit-during-inspection")
    if proc is None or proc.poll() is not None:
        raise HTTPException(409, "exit-during-inspection scenario not running")
    os.kill(proc.pid, signal.SIGTERM)
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        raise HTTPException(500, "holder did not exit after SIGTERM")
    _processes.pop("exit-during-inspection", None)
    status = _read_status("exit-during-inspection") or {}
    _status_cache["exit-during-inspection"] = status
    return {"released": True, "final_status": status}


@app.get("/scenarios/status")
def scenarios_status() -> dict:
    result = {}
    for name, proc in list(_processes.items()):
        result[name] = {
            "alive": proc.poll() is None,
            "status": _read_status(name) or _status_cache.get(name),
        }
    return result


@app.delete("/scenarios")
def cleanup() -> dict:
    for name in list(_processes):
        _kill(name)
    return {"cleaned": True}


# --------------------------------------------------------------------------- #
# IPv4 TCP 端口预留 + 样例子进程交接式启动
# --------------------------------------------------------------------------- #
class ReserveRequest(BaseModel):
    port: int = Field(..., ge=1, le=65535, description="要占住的 IPv4 TCP 端口")
    ttl_seconds: float = Field(
        60.0, gt=0, le=3600, description="预留有效期（秒），须在此前完成接手"
    )
    bind_address: str = Field(
        "0.0.0.0", description="bind 地址；默认监听全部 IPv4 地址"
    )


def _raise_http(exc: ReservationError) -> None:
    raise HTTPException(
        status_code=exc.status_code,
        detail={"code": exc.code, "message": exc.detail},
    ) from exc


@app.post("/ports/reservations", status_code=201, tags=["ports"])
def create_reservation(req: ReserveRequest) -> dict:
    """预留端口：只 bind、不 listen，返回预留编号和到期时间。

    端口已被其它进程占用（或已有有效预留）时返回 409。
    """
    if req.bind_address != "0.0.0.0":
        # 只接受明确的 IPv4 字面量，避免把主机名/IPv6 等带进 AF_INET bind。
        try:
            ipaddress.IPv4Address(req.bind_address)
        except ValueError:
            raise HTTPException(
                status_code=422,
                detail={"code": "invalid_bind_address", "message": req.bind_address},
            )
    try:
        res = reservations.reserve(req.port, req.ttl_seconds, req.bind_address)
    except ReservationError as exc:
        _raise_http(exc)
    result = reservations.to_dict(res)
    result["hint"] = (
        f'POST /ports/reservations/{res.id}/launch 启动样例；'
        f"样例会回传该编号并等待客户端断开"
    )
    return result


@app.post("/ports/reservations/{reservation_id}/launch", tags=["ports"])
def launch_reservation(reservation_id: str) -> dict:
    """凭预留编号启动样例子进程，并等待其在到期前确认接手。

    - 同一编号至多启动一次；重复启动返回 409。
    - 到期未接手返回 504，启动失败返回 502；两种情况都在返回前完成
      作废编号、回收进程、释放端口。
    - 成功返回样例 PID 与端口；样例只服务一条连接。
    """
    try:
        res = reservations.launch(reservation_id)
    except ReservationError as exc:
        _raise_http(exc)
    return reservations.to_dict(res)


@app.get("/ports/reservations", tags=["ports"])
def list_reservations() -> dict:
    return {"reservations": [reservations.to_dict(r) for r in reservations.list()]}


@app.get("/ports/reservations/{reservation_id}", tags=["ports"])
def get_reservation(reservation_id: str) -> dict:
    try:
        res = reservations.get(reservation_id)
    except ReservationNotFoundError as exc:
        _raise_http(exc)
    return reservations.to_dict(res)


@app.delete("/ports/reservations/{reservation_id}", tags=["ports"])
def cancel_reservation(reservation_id: str) -> dict:
    """作废预留：终止样例（若有）、释放端口；返回前完成清理。"""
    try:
        res = reservations.cancel(reservation_id)
    except ReservationNotFoundError as exc:
        _raise_http(exc)
    return reservations.to_dict(res)
