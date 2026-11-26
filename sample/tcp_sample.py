"""TCP 样例进程：接手预留端口，服务一条连接，回传预留编号后等客户端断开。

由 ``port_reservations.ReservationManager`` 通过 ``pass_fds`` 拉起：
``--fd`` 是父进程已经 bind（未 listen）的 socket；本进程对同一个 socket
调用 ``listen``，因此端口占用从预留到样例服务期间没有断档。

就绪协议
--------
1. ``listen`` 成功后，向 ``--ready-fd`` 写入一行 JSON
   （``reservation_id`` / ``pid`` / ``port`` / ``listening``）；
2. 在 ``--accept-timeout`` 内接受一条连接；
3. 向客户端发送预留编号（一行文本，换行结尾），随后关闭监听 socket，
   不再接受第二条连接；
4. 等待客户端断开（读到 EOF 或出错），随后进程退出，端口释放。

接受不到连接、发送失败等情况会向 ready 管道写入错误（若仍可写），
并以非零码退出；父进程会据此判定启动失败。
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
import time
from typing import Optional

def _write_ready(fd: Optional[int], payload: dict) -> None:
    if fd is None:
        return
    try:
        os.write(fd, (json.dumps(payload) + "\n").encode("utf-8"))
    except OSError:
        pass


def serve(
    listen_fd: int,
    reservation_id: str,
    ready_fd: Optional[int],
    accept_timeout: float,
    hold_seconds: float,
) -> int:
    sock = socket.socket(fileno=listen_fd)
    try:
        sock.listen(1)
        port = sock.getsockname()[1]
        _write_ready(
            ready_fd,
            {
                "reservation_id": reservation_id,
                "pid": os.getpid(),
                "port": port,
                "listening": True,
            },
        )
    except OSError as exc:
        _write_ready(
            ready_fd,
            {
                "reservation_id": reservation_id,
                "pid": os.getpid(),
                "error": f"listen failed: {exc}",
                "listening": False,
            },
        )
        sock.close()
        return 1
    finally:
        # 子进程不再需要写端；关闭它让父进程读到 EOF。
        if ready_fd is not None:
            try:
                os.close(ready_fd)
            except OSError:
                pass

    try:
        sock.settimeout(accept_timeout)
        try:
            conn, peer = sock.accept()
        except socket.timeout:
            print(
                f"sample: no client connected within {accept_timeout}s",
                file=sys.stderr,
            )
            return 2
        # 只服务一条连接：立刻关闭监听 socket，后续连接会被拒绝。
        sock.close()

        with conn:
            conn.sendall((reservation_id + "\n").encode("utf-8"))
            print(
                f"sample: served reservation {reservation_id} to "
                f"{peer[0]}:{peer[1]}",
                file=sys.stderr,
            )
            # 等客户端主动断开，最多再等 hold_seconds。
            conn.settimeout(hold_seconds)
            deadline = time.monotonic() + hold_seconds
            while time.monotonic() < deadline:
                try:
                    chunk = conn.recv(1024)
                except socket.timeout:
                    break
                if not chunk:
                    break
                # 客户端发来的内容不影响服务语义，继续读到 EOF。
    finally:
        try:
            sock.close()
        except OSError:
            pass
    return 0


def parse_args(argv: Optional[list] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fd", type=int, required=True, help="已 bind 的监听 socket FD")
    parser.add_argument("--ready-fd", type=int, default=None, help="就绪确认管道写端")
    parser.add_argument("--reservation-id", required=True)
    parser.add_argument("--port", type=int, default=0, help="仅用于日志核对")
    parser.add_argument(
        "--accept-timeout",
        type=float,
        default=300.0,
        help="等待客户端连接的秒数",
    )
    parser.add_argument(
        "--hold-seconds",
        type=float,
        default=300.0,
        help="客户端连接后最长等待其断开的秒数",
    )
    return parser.parse_args(argv)


def main(argv: Optional[list] = None) -> int:
    args = parse_args(argv)
    return serve(
        listen_fd=args.fd,
        reservation_id=args.reservation_id,
        ready_fd=args.ready_fd,
        accept_timeout=args.accept_timeout,
        hold_seconds=args.hold_seconds,
    )


if __name__ == "__main__":
    sys.exit(main())
