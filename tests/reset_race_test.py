#!/usr/bin/env python3
"""复位竞态回归测试（真实发送端 + 真实 h2 连接）。

覆盖场景：
1. 复位后立刻重开下载：上一轮连接迟到的「断开消息」不得关闭新连接；
2. 复位无需等待旧连接收尾，下一轮可以立即开始；
3. 收到旧连接的断开消息后，新一轮暂停的 file-b 仍可沿本轮已打开的流
   继续下载，并通过 SHA-256 校验；
4. 复位前发出的「继续/取消」请求若在复位后才到，API/页面提示「操作已过期」，
   新一轮同号流保持原状；
5. 多轮「复位 → 立即重开」压力下，连接与新流始终正常。
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "receiver"))
sys.path.insert(0, os.path.join(ROOT, "sender"))

from h2_client import (  # noqa: E402
    ExpiredOperationError,
    H2ClientManager,
)

PORT = int(os.environ.get("TEST_RACE_SENDER_PORT", "18081"))
DATA_DIR = os.path.join(ROOT, "tests", "_data_race")
DOWNLOAD_DIR = os.path.join(ROOT, "tests", "_downloads_race")

PASS, FAIL = 0, 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✔ {name}")
    else:
        FAIL += 1
        print(f"  ✘ {name} {detail}")


def wait_for(predicate, timeout: float = 10.0, interval: float = 0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def stream(st: dict, sid: int) -> dict:
    return next(s for s in st["streams"] if s["stream_id"] == sid)


def wait_paused(mgr: H2ClientManager, sid: int = 3) -> bool:
    return wait_for(
        lambda: stream(mgr.status(), sid)["receiver_window_remaining"] == 0
        and stream(mgr.status(), sid)["paused"]
    )


def simulate_stale_disconnect(mgr: H2ClientManager, stale_epoch: int) -> None:
    """确定性地模拟「旧读线程晚到才处理断开」的收尾动作。

    真实运行时，复位会 shutdown 旧 socket，旧读线程可能在复位后、新连接
    建立后才从 recv() 醒来并走到收尾逻辑；这里直接以旧代际号调用同一收尾
    路径，验证它不会误伤当前连接。
    """
    with mgr._lock:
        mgr._teardown_locked(stale_epoch)


def main() -> int:
    subprocess.run(
        [sys.executable, os.path.join(ROOT, "sender", "generate_files.py")],
        check=True, env={**os.environ, "H2DEMO_DATA_DIR": DATA_DIR},
    )
    with open(os.path.join(DATA_DIR, "manifest.json"), encoding="utf-8") as fh:
        manifest = json.load(fh)["files"]

    sender = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "sender", "h2_server.py")],
        env={**os.environ,
             "H2DEMO_DATA_DIR": DATA_DIR,
             "H2DEMO_SENDER_HOST": "127.0.0.1",
             "H2DEMO_SENDER_PORT": str(PORT)},
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    try:
        if not wait_for(lambda: sender.poll() is None and _port_open(PORT)):
            print(sender.stdout.read() if sender.stdout else "no logs")
            return 1

        mgr = H2ClientManager("127.0.0.1", PORT, DOWNLOAD_DIR)

        print("\n[1] 第一轮：两路流，file-b 暂停")
        mgr.start_demo()
        check("第一轮连接建立", mgr.status()["connected"])
        check("第一轮 file-b 暂停并耗尽窗口", wait_paused(mgr))
        old_gen = mgr.status()["generation"]
        old_epoch = mgr.status()["connection_epoch"]
        old_buffered = stream(mgr.status(), 3)["buffered"]
        check("第一轮暂停流缓冲已撑满 64 KiB", old_buffered == 64 * 1024,
              f"buffered={old_buffered}")

        print("\n[2] 复位后立即重开：不等旧连接收尾、旧断开消息不得关新连接")
        old_reader = mgr._reader
        t0 = time.time()
        mgr.reset_demo()
        reset_cost = time.time() - t0
        check("复位立即返回，不等待旧读线程退出", reset_cost < 1.0,
              f"{reset_cost:.3f}s")
        check("复位后轮次 +1", mgr.status()["generation"] == old_gen + 1)
        # 旧读线程应被 shutdown 及时唤醒并退出，不残留、不误收新连接的帧
        old_reader.join(timeout=2.0)
        check("旧连接读线程在复位后自行退出（无泄漏）", not old_reader.is_alive())
        mgr.start_demo()
        st = mgr.status()
        check("复位后立即重开成功（新连接已建立）", st["connected"] is True)
        check("新一轮仍在第 2 轮", st["generation"] == old_gen + 1)
        check("新一轮复用了同号流 1 / 3",
              {s["stream_id"] for s in st["streams"]} == {1, 3})
        check("新一轮 file-b 从暂停状态开始", stream(st, 3)["paused"] is True)
        check("新连接使用新的读线程",
              mgr._reader is not None and mgr._reader is not old_reader
              and mgr._reader.is_alive())

        # 模拟上一轮连接的断开消息在新连接建立之后才被处理
        simulate_stale_disconnect(mgr, old_epoch)
        st = mgr.status()
        check("旧连接迟到的断开消息未关闭新连接", st["connected"] is True)
        check("旧连接迟到的断开消息未改写新一轮流",
              {s["stream_id"] for s in st["streams"]} == {1, 3}
              and stream(st, 3)["paused"] is True
              and stream(st, 3)["status"] == "open")
        check("新读线程未受旧连接断开影响", mgr._reader.is_alive())

        print("\n[3] 新一轮 file-a 完成；暂停的 file-b 仍可沿本轮流继续")
        ok = wait_for(lambda: stream(mgr.status(), 1)["status"] == "completed")
        check("新一轮 file-a 在同一连接上完成", ok)
        s1 = stream(mgr.status(), 1)
        check("新一轮 file-a SHA-256 一致", s1["sha256_match"] is True)
        check("新一轮 file-b 暂停且窗口耗尽", wait_paused(mgr))

        # 复位前发出的动作在复位后才到 → 过期
        print("\n[4] 复位前的继续/取消请求在复位后到达 → 已过期且不影响新流")
        before = stream(mgr.status(), 3)
        try:
            mgr.resume(3, generation=old_gen)
            expired_resume = False
        except ExpiredOperationError as exc:
            expired_resume = "过期" in str(exc)
        check("旧的继续请求被拒绝并提示已过期", expired_resume)
        try:
            mgr.cancel(3, generation=old_gen)
            expired_cancel = False
        except ExpiredOperationError as exc:
            expired_cancel = "过期" in str(exc)
        check("旧的取消请求被拒绝并提示已过期", expired_cancel)
        after = stream(mgr.status(), 3)
        check("新一轮同号流保持原状（仍暂停、缓冲未变、未取消）",
              after["paused"] is True and after["status"] == "open"
              and after["buffered"] == before["buffered"]
              and after["consumed"] == before["consumed"])

        # 用当前轮次继续，沿本轮已打开的流收齐 file-b
        mgr.resume(3, generation=mgr.status()["generation"])
        ok = wait_for(lambda: stream(mgr.status(), 3)["status"] == "completed")
        check("收到旧断开消息后 file-b 仍沿本轮流完成", ok)
        s3 = stream(mgr.status(), 3)
        check("本轮 file-b 字节数正确",
              s3["consumed"] == manifest["file-b"]["size"],
              f"consumed={s3['consumed']}")
        check("本轮 file-b SHA-256 一致", s3["sha256_match"] is True)
        with open(s3["output_path"], "rb") as fh:
            check("本轮 file-b 落盘哈希与清单一致",
                  hashlib.sha256(fh.read()).hexdigest()
                  == manifest["file-b"]["sha256"])

        print("\n[5] 多轮「复位 → 立即重开」压力")
        rounds_ok = True
        for i in range(5):
            mgr.reset_demo()
            mgr.start_demo()
            ok = wait_for(
                lambda: stream(mgr.status(), 1)["status"] == "completed", 15)
            connected = mgr.status()["connected"]
            if not (ok and connected):
                rounds_ok = False
                print(f"    第 {i + 1} 轮失败 connected={connected} done={ok}")
                break
        check("5 轮复位重开后每轮 file-a 均完成且连接存活", rounds_ok)
        check("多轮后暂停流仍正常", wait_paused(mgr))

        print("\n[6] Flask API：过期请求返回 409 并由页面提示")
        os.environ.setdefault("H2DEMO_SENDER_HOST", "127.0.0.1")
        os.environ["H2DEMO_SENDER_PORT"] = str(PORT)
        os.environ["H2DEMO_DOWNLOAD_DIR"] = DOWNLOAD_DIR
        import importlib
        import app as flask_app
        importlib.reload(flask_app)
        client = flask_app.app.test_client()
        web_mgr = flask_app.manager

        web_mgr.start_demo()
        check("页面侧第一轮 file-b 暂停", wait_paused(web_mgr))
        stale_gen = web_mgr.status()["generation"]
        web_mgr.reset_demo()
        web_mgr.start_demo()
        cur_gen = web_mgr.status()["generation"]
        check("页面侧新一轮轮次递增", cur_gen == stale_gen + 1)

        r = client.post("/api/resume/3", json={"generation": stale_gen})
        check("过期继续请求返回 409", r.status_code == 409)
        body = r.get_json()
        check("响应标记 expired 且提示已过期",
              body.get("expired") is True and "过期" in body.get("error", ""))
        r = client.post("/api/cancel/3", json={"generation": stale_gen})
        check("过期取消请求返回 409", r.status_code == 409)
        snap = stream(web_mgr.status(), 3)
        check("API 侧新一轮同号流保持原状",
              snap["paused"] is True and snap["status"] == "open")

        r = client.post("/api/resume/3", json={"generation": cur_gen})
        check("携带当前轮次的继续请求返回 200", r.status_code == 200)
        ok = wait_for(
            lambda: stream(web_mgr.status(), 3)["status"] == "completed")
        check("API 侧 file-b 完成且哈希一致",
              ok and stream(web_mgr.status(), 3)["sha256_match"] is True)

        html = client.get("/").get_data(as_text=True)
        check("页面包含轮次显示与过期提示逻辑",
              "generation" in html and "currentGeneration" in html)

    finally:
        sender.terminate()
        try:
            sender.wait(timeout=5)
        except subprocess.TimeoutExpired:
            sender.kill()

    print(f"\n结果：{PASS} 通过, {FAIL} 失败")
    return 1 if FAIL else 0


def _port_open(port: int) -> bool:
    import socket
    with socket.socket() as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", port)) == 0


if __name__ == "__main__":
    sys.exit(main())
