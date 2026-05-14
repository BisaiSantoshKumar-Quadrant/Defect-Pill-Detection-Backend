from fastapi import FastAPI, WebSocket
from confluent_kafka import Consumer
import asyncio
import json

app = FastAPI()

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):

    await websocket.accept()

    consumer = Consumer({
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'frontend-bridge-group',
        'auto.offset.reset': 'latest'
    })

    # ONLY inspection results needed
    consumer.subscribe(['inspection-results'])

    print("🟢 WebSocket Bridge Running...")

    try:
        while True:

            msg = consumer.poll(0.1)

            if msg is None:
                await asyncio.sleep(0.01)
                continue

            if msg.error():
                print("Kafka Error:", msg.error())
                continue

            # IMPORTANT FIX
            data = json.loads(msg.value().decode('utf-8'))

            print("\n📨 DATA FROM KAFKA:")
            print(data)

            # Send FULL payload to frontend
            await websocket.send_json(data)

    except Exception as e:
        print(f"WebSocket Error: {e}")

    finally:
        consumer.close()