"""UPS 样例查询 HTTP 子进程。

由 ups_gateway.supervisor 以独立子进程方式拉起，只监听 127.0.0.1 的分配端口。
- GET /healthz      就绪探测
- GET /ups/status   返回 UPS 样例状态 + 本进程 PID / 代际号（换代后 PID 必然变化）
- GET /ups/partial  分块慢速响应，用于演练"旧进程退出时半截响应被截断、
                     绝不会交给新进程续写"
- 环境变量 UPS_FAIL_START=1 时启动即非零退出，模拟启动失败。
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import time

from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.routing import Route
import uvicorn

GENERATION_ID = os.environ.get("UPS_GENERATION_ID", "gen-unknown")
PID = os.getpid()
STARTED_WALL = time.time()


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


# 就绪探测演练参数（仅在网关 /control/start 显式请求时由 supervisor 注入）：
# UPS_HEALTH_DELAY_S       收到 /healthz 后延迟回包的秒数（制造迟到回包）
# UPS_HEALTH_CHUNK_SIZE    >0 时把健康响应按该字节数拆成多次 TCP 写入
# UPS_HEALTH_CHUNK_DELAY_S 每次分段写入之间的间隔秒数
HEALTH_DELAY_S = max(0.0, _env_float("UPS_HEALTH_DELAY_S", 0.0))
HEALTH_CHUNK_SIZE = _env_int("UPS_HEALTH_CHUNK_SIZE", 0)
HEALTH_CHUNK_DELAY_S = max(0.0, _env_float("UPS_HEALTH_CHUNK_DELAY_S", 0.0))

app = FastAPI(title="UPS sample worker", version="1.0.0")


def _sample_ups() -> dict:
    # 固定样例数据；少量随时间波动，让两次查询可区分但不影响断言
    return {
        "model": "APC Smart-UPS SMT3000 (样例)",
        "manufacturer": "SampleUPS",
        "state": "online",
        "on_battery": False,
        "battery": {
            "capacity_pct": 97,
            "runtime_min": 42,
            "voltage_v": 54.2,
            "temperature_c": 27.5,
            "replace_due": False,
        },
        "output": {
            "voltage_v": 230.1,
            "frequency_hz": 50.0,
            "load_w": 1820,
            "load_pct": 61,
            "current_a": 7.9,
        },
        "input": {"voltage_v": 229.4, "frequency_hz": 50.0, "brownout": False},
        "alarms": [],
    }


def _healthz_payload() -> bytes:
    return json.dumps(
        {
            "ok": True,
            "pid": PID,
            "generation": GENERATION_ID,
            "uptime_s": round(time.time() - STARTED_WALL, 3),
        }
    ).encode("utf-8")


class _RawSegmentedHealthResponse:
    """绕过 Starlette/uvicorn 的响应封装，直接按 ASGI 发送完整 HTTP 字节。

    这样可以精确控制：自管 Content-Length + Connection: close（回完即关），
    并把响应拆成多次带间隔的 http.response.send_message，强制健康响应经多个
    TCP 段到达网关，用于演练网关"分段收齐后再判定就绪"。
    由下方 _HealthzASGI 以纯 ASGI 应用方式调用，FastAPI 不会对它做 JSON 序列化。
    """

    def __init__(self, payload: bytes, chunk_size: int, chunk_delay_s: float) -> None:
        self._payload = payload
        self._chunk_size = chunk_size
        self._chunk_delay_s = chunk_delay_s
        self.media_type = "application/json"

    async def __call__(self, scope, receive, send) -> None:  # type: ignore[no-untyped-def]
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(self._payload)).encode("ascii")),
                    (b"connection", b"close"),
                ],
            }
        )
        step = self._chunk_size
        body = self._payload
        last = len(body) - step
        for i in range(0, len(body), step):
            piece = body[i : i + step]
            # 仅最后一块带 more_body=False，配合 Connection: close 回完即关。
            await send(
                {
                    "type": "http.response.body",
                    "body": piece,
                    "more_body": i < last,
                }
            )
            if self._chunk_delay_s > 0 and i < last:
                await asyncio.sleep(self._chunk_delay_s)


class _HealthzASGI:
    """纯 ASGI 健康端点：支持延迟回包与分段发送，字节完全自控。

    作为 ASGI 应用类挂到 starlette Route 上（不会被 FastAPI 当返回值序列化）。
    - 延迟（迟到回包演练）：先 sleep 再响应，验证网关到期丢弃迟到确认、回收候选；
    - 分段（分段到达演练）：响应体拆成多次带间隔的 send_message，强制多个 TCP 段。
    未开启演练参数时行为与普通 JSON 健康响应完全一致。
    """

    async def __call__(self, scope, receive, send) -> None:  # type: ignore[no-untyped-def]
        if HEALTH_DELAY_S > 0:
            await asyncio.sleep(HEALTH_DELAY_S)
        body = _healthz_payload()
        if HEALTH_CHUNK_SIZE > 0:
            await _RawSegmentedHealthResponse(
                body, HEALTH_CHUNK_SIZE, HEALTH_CHUNK_DELAY_S
            )(scope, receive, send)
            return
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode("ascii")),
                    (b"connection", b"close"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body, "more_body": False})


# 用纯 ASGI 的显式 Route 承载 /healthz（不经 FastAPI 序列化，保证分段/延迟
# 演练时字节与发送节奏完全可控）；插到路由表最前以优先于默认路由匹配。
app.router.routes.insert(0, Route("/healthz", _HealthzASGI(), methods=["GET"]))


@app.get("/ups/status")
async def ups_status() -> JSONResponse:
    payload = {
        "service": "ups-status",
        "sample": True,
        "generation": GENERATION_ID,
        "pid": PID,
        "started_at": round(STARTED_WALL, 3),
        "queried_at": round(time.time(), 3),
        "ups": _sample_ups(),
    }
    # 显式响应头也带 PID/代际，方便裸 TCP 中继场景下核对连接钉定关系
    return JSONResponse(
        payload,
        headers={"X-Ups-Pid": str(PID), "X-Ups-Generation": GENERATION_ID},
    )


@app.get("/ups/partial")
async def ups_partial(
    chunks: int = Query(default=40, ge=1, le=1000),
    delay: float = Query(default=0.25, ge=0.0, le=30.0),
) -> StreamingResponse:
    """慢速分块流：每块带 seq 与本进程 pid/代际，最后一块才是 done 标记。"""

    async def stream():
        for seq in range(chunks):
            yield (
                '{"seq":%d,"pid":%d,"generation":"%s","pad":"%s"}\n'
                % (seq, PID, GENERATION_ID, "x" * 48)
            ).encode("utf-8")
            await asyncio.sleep(delay)
        yield b'{"done":true,"pid":%d,"generation":"%s"}\n' % (
            PID,
            GENERATION_ID.encode("utf-8"),
        )

    return StreamingResponse(
        stream(),
        media_type="application/x-ndjson",
        headers={
            "X-Ups-Pid": str(PID),
            "X-Ups-Generation": GENERATION_ID,
            "X-Stream-Chunks": str(chunks),
        },
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="UPS sample HTTP worker subprocess")
    parser.add_argument("--port", type=int, required=True, help="loopback HTTP port")
    parser.add_argument("--generation", default=GENERATION_ID, help="generation id")
    args = parser.parse_args()

    if os.environ.get("UPS_FAIL_START") == "1":
        # 模拟 UPS 硬件握手 / 端口占用等启动失败：打印原因后非零退出。
        print(
            f"[worker {args.generation} pid={os.getpid()}] "
            "simulated startup failure: UPS controller handshake timeout "
            "(UPS_FAIL_START=1)",
            file=__import__("sys").stderr,
            flush=True,
        )
        raise SystemExit(3)

    print(
        f"[worker {args.generation} pid={os.getpid()}] listening on 127.0.0.1:{args.port}"
        + (
            f" (healthz sim: delay={HEALTH_DELAY_S:g}s chunk={HEALTH_CHUNK_SIZE}B"
            f" chunk_delay={HEALTH_CHUNK_DELAY_S:g}s)"
            if HEALTH_DELAY_S > 0 or HEALTH_CHUNK_SIZE > 0
            else ""
        ),
        flush=True,
    )
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
