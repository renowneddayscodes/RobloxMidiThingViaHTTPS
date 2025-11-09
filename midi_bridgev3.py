from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
import mido
import threading
import asyncio
import httpx
import time
import json
from queue import SimpleQueue

app = FastAPI()

latest_msg = {
    "note": None,
    "velocity": None,
    "channel": None,
    "device": None
}

ROBX_ENDPOINT = "http://71.62.75.141:5000/latest-midi"
midi_queue = SimpleQueue()

@app.get("/")
async def index():
    return {"status": "MIDI Bridge is running."}

@app.post("/latest-midi")
async def receive_midi(request: Request):
    global latest_msg
    try:
        body = await request.body()
        latest_msg = json.loads(body)
        print("✅ Received MIDI:", latest_msg)
        return JSONResponse(content={"status": "ok"})
    except Exception as e:
        print("❌ Error parsing MIDI:", e)
        return JSONResponse(content={"error": str(e)}, status_code=500)

@app.get("/latest-midi")
async def get_latest_midi():
    global latest_msg
    if latest_msg["note"] is None:
        return JSONResponse(content={"note": None})  # No active note
    return JSONResponse(content=latest_msg)

import datetime

async def send_midi(data, client):
    data["timestamp"] = datetime.datetime.utcnow().isoformat()
    print("📤 Sending MIDI:", data)
    start = time.time()
    try:
        await client.post(ROBX_ENDPOINT, json=data)
        print(f"⏱️ Sent in {round((time.time() - start)*1000)} ms")
    except Exception as e:
        print("❌ Failed to send MIDI:", e)


def listen_to_device(device_name):
    try:
        with mido.open_input(device_name) as port:
            print(f"🎧 Listening to: {device_name}")
            for msg in port:
                if msg.type == 'note_on' and msg.velocity > 0:
                    midi_queue.put({
                        "note": msg.note,
                        "velocity": msg.velocity,
                        "channel": msg.channel,
                        "device": device_name,
                        "event": "note_on"
                    })
                elif msg.type == 'note_off' or (msg.type == 'note_on' and msg.velocity == 0):
                    midi_queue.put({
                        "note": msg.note,
                        "velocity": msg.velocity,
                        "channel": msg.channel,
                        "device": device_name,
                        "event": "note_off"
                    })
    except Exception as e:
        print(f"❌ Could not open {device_name}: {e}")

async def midi_dispatcher():
    async with httpx.AsyncClient() as client:
        while True:
            if not midi_queue.empty():
                data = midi_queue.get()
                await send_midi(data, client)
            await asyncio.sleep(0.001)  # 1ms polling

def start_loop(loop):
    asyncio.set_event_loop(loop)
    loop.create_task(midi_dispatcher())
    loop.run_forever()

for name in mido.get_input_names():
    loop = asyncio.new_event_loop()
    threading.Thread(target=start_loop, args=(loop,), daemon=True).start()
    threading.Thread(target=listen_to_device, args=(name,), daemon=True).start()
