
import asyncio
import os

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from TikTokLive import TikTokLiveClient
from TikTokLive.events import (
    CommentEvent,
    GiftEvent,
    FollowEvent,
    ShareEvent,
)

app = FastAPI(title="Phuc Co Truong Live Bot")

# Thay bằng ID TikTok của tài khoản đang LIVE
TIKTOK_USERNAME = "TEN_TIKTOK_CUA_BAN"

clients = set()
live_client = None


async def send_event(data):
    disconnected = set()

    for ws in clients:
        try:
            await ws.send_json(data)
        except Exception:
            disconnected.add(ws)

    clients.difference_update(disconnected)


@app.get("/")
async def home():
    return {
        "bot": "PHUC CO TRUONG LIVE BOT",
        "status": "running"
    }


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)

    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        clients.discard(ws)


@app.on_event("startup")
async def start_bot():
    global live_client

    username = TIKTOK_USERNAME.strip().lstrip("@")

    if not username or username == "TEN_TIKTOK_CUA_BAN":
        print("Hay cau hinh TikTok username!")
        return

    live_client = TikTokLiveClient(unique_id=username)

    @live_client.on(CommentEvent)
    async def on_comment(event):
        await send_event({
            "type": "comment",
            "name": event.user.nickname,
            "text": event.comment,
            "say": f"{event.user.nickname} bình luận: {event.comment}"
        })

    @live_client.on(GiftEvent)
    async def on_gift(event):
        if event.streaking:
            return

        name = event.user.nickname
        gift = event.gift.name
        count = event.repeat_count

        message = f"Cảm ơn {name} đã tặng {gift}"

        if count > 1:
            message += f", số lượng {count}"

        await send_event({
            "type": "gift",
            "name": name,
            "gift": gift,
            "say": message
        })

    @live_client.on(FollowEvent)
    async def on_follow(event):
        await send_event({
            "type": "follow",
            "say": f"Cảm ơn {event.user.nickname} đã theo dõi!"
        })

    @live_client.on(ShareEvent)
    async def on_share(event):
        await send_event({
            "type": "share",
            "say": f"Cảm ơn {event.user.nickname} đã chia sẻ LIVE!"
        })

    asyncio.create_task(live_client.start())


@app.on_event("shutdown")
async def stop_bot():
    if live_client and live_client.connected:
        await live_client.disconnect()
