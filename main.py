
import asyncio
import re
import json

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from TikTokLive import TikTokLiveClient
from TikTokLive.events import (
    CommentEvent,
    GiftEvent,
    FollowEvent,
    ShareEvent,
)

app = FastAPI(title="Phuc Co Truong Live Bot")

MAX_SESSIONS = 3
active_sessions = set()
session_lock = asyncio.Lock()


@app.get("/")
async def home():
    return {
        "bot": "PHUC CO TRUONG LIVE BOT",
        "status": "running",
        "active_sessions": len(active_sessions),
        "max_sessions": MAX_SESSIONS
    }


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()

    client = None
    task = None
    reserved = False

    async def send(data):
        try:
            await ws.send_json(data)
        except Exception:
            pass

    async def stop_bot():
        nonlocal client, task, reserved

        if client:
            try:
                if client.connected:
                    await client.disconnect()
            except Exception:
                pass

        if task and not task.done():
            task.cancel()

        if task:
            await asyncio.gather(task, return_exceptions=True)

        client = None
        task = None

        if reserved:
            async with session_lock:
                active_sessions.discard(ws)
            reserved = False

    try:
        while True:
            raw = await ws.receive_text()

            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                await send({"type": "error", "say": "Dữ liệu không hợp lệ"})
                continue

            action = data.get("action")

            if action == "stop":
                await stop_bot()
                await send({
                    "type": "status",
                    "say": "Đã ngắt kết nối LIVE"
                })
                continue

            if action != "start":
                continue

            if client:
                await send({
                    "type": "error",
                    "say": "Bạn đang có phiên LIVE hoạt động"
                })
                continue

            username = str(data.get("username", "")).strip().lstrip("@")

            if not re.fullmatch(r"[A-Za-z0-9._]{2,24}", username):
                await send({
                    "type": "error",
                    "say": "ID TikTok không hợp lệ"
                })
                continue

            async with session_lock:
                if len(active_sessions) >= MAX_SESSIONS:
                    await send({
                        "type": "error",
                        "say": "Máy chủ đã đủ số phiên LIVE"
                    })
                    continue

                active_sessions.add(ws)
                reserved = True

            try:
                client = TikTokLiveClient(unique_id=username)

                @client.on(CommentEvent)
                async def on_comment(event):
                    name = event.user.nickname
                    comment = event.comment

                    await send({
                        "type": "comment",
                        "name": name,
                        "text": comment,
                        "say": f"{name} bình luận: {comment}"
                    })

                @client.on(GiftEvent)
                async def on_gift(event):
                    if event.streaking:
                        return

                    name = event.user.nickname
                    gift = event.gift.name
                    count = event.repeat_count

                    message = f"Cảm ơn {name} đã tặng {gift}"

                    if count > 1:
                        message += f", số lượng {count}"

                    await send({
                        "type": "gift",
                        "name": name,
                        "gift": gift,
                        "say": message
                    })

                @client.on(FollowEvent)
                async def on_follow(event):
                    await send({
                        "type": "follow",
                        "say": f"Cảm ơn {event.user.nickname} đã theo dõi!"
                    })

                @client.on(ShareEvent)
                async def on_share(event):
                    await send({
                        "type": "share",
                        "say": f"Cảm ơn {event.user.nickname} đã chia sẻ LIVE!"
                    })

                task = asyncio.create_task(client.start())

                await send({
                    "type": "status",
                    "say": f"Đang kết nối TikTok @{username}"
                })

            except Exception as error:
                await send({
                    "type": "error",
                    "say": f"Không thể khởi động bot: {str(error)[:150]}"
                })
                await stop_bot()

    except WebSocketDisconnect:
        pass

    finally:
        await stop_bot()

