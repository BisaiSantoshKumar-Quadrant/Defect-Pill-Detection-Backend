from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from confluent_kafka import Consumer
import asyncio
import json
import os
import base64
import cv2
import numpy as np
from typing import Optional
from datetime import datetime

app = FastAPI()
print("BRIDGE LOADED SUCCESSFULLY")
# ─── ADD THIS SECTION ───
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
    "http://localhost:5173",
    "http://127.0.0.1:5173"
    ], # Your Vite frontend URL
    allow_methods=["*"],                     # Allow all actions (GET, POST, etc.)
    allow_headers=["*"],                     # Allow all headers
    allow_credentials=True,
)

# -----------------------------------------------
# 📁 BATCH STORAGE ROOT
# -----------------------------------------------
BATCHES_ROOT = os.path.join(os.path.dirname(__file__), "detected_images") # Updated to match ai_worker.py
os.makedirs(BATCHES_ROOT, exist_ok=True)


# -----------------------------------------------
# 🧰 HELPER: Create a new batch folder
# -----------------------------------------------
def create_batch_folder() -> str:
    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    batch_name = f"batch_{timestamp}"
    batch_path = os.path.join(BATCHES_ROOT, batch_name)
    os.makedirs(os.path.join(batch_path, "images"), exist_ok=True)
    return batch_path


# -----------------------------------------------
# 🧰 HELPER: Save annotated image to batch folder
# -----------------------------------------------
def save_annotated_image(batch_path: str, filename: str, image_base64: str) -> str:
    """
    Decodes the base64 image (already YOLO-annotated by ai_worker.py)
    and saves it to the batch's images/ subfolder.
    Returns the relative path stored in results.json.
    """
    try:
        img_bytes = base64.b64decode(image_base64)
        np_arr = np.frombuffer(img_bytes, np.uint8)
        img = cv2.imdecode(np_arr, cv2.IMREAD_COLOR)

        # Use original filename, sanitize just in case
        safe_name = os.path.basename(filename)
        img_save_path = os.path.join(batch_path, "images", safe_name)
        cv2.imwrite(img_save_path, img)
        return safe_name
    except Exception as e:
        print(f"⚠️ Image save error: {e}")
        return ""


# -----------------------------------------------
# 🧰 HELPER: Write summary + results to disk
# -----------------------------------------------
def close_batch(batch_path: str, results: list):
    if not results:
        return

    total = len(results)
    accepted = sum(1 for r in results if r["status"] == "ACCEPTED")
    rejected = total - accepted
    total_pills = sum(r["total_pills"] for r in results)
    good_pills = sum(r["good_pills"] for r in results)
    defective_pills = sum(r["defective_pills"] for r in results)
    avg_defect_pct = (
        round(sum(r["defect_percentage"] for r in results) / total, 2)
        if total > 0 else 0
    )

    summary = {
        "batch_name": os.path.basename(batch_path),
        "created_at": os.path.basename(batch_path).replace("batch_", ""),
        "total_images": total,
        "accepted": accepted,
        "rejected": rejected,
        "total_pills": total_pills,
        "good_pills": good_pills,
        "defective_pills": defective_pills,
        "avg_defect_percentage": avg_defect_pct,
    }

    # Write summary.json
    with open(os.path.join(batch_path, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)

    # Write results.json (per-image detail, NO image data — only filename reference)
    results_clean = [
        {k: v for k, v in r.items() if k != "image"}
        for r in results
    ]
    with open(os.path.join(batch_path, "results.json"), "w") as f:
        json.dump(results_clean, f, indent=2)

    print(f"✅ Batch closed: {os.path.basename(batch_path)} ({total} images)")


# -----------------------------------------------
# 🌐 REST: List all batches with their summaries
# -----------------------------------------------
@app.get("/batches")
def list_batches():

    batches = []

    if not os.path.exists(BATCHES_ROOT):
        return batches

    for folder in sorted(os.listdir(BATCHES_ROOT), reverse=True):

        folder_path = os.path.join(
            BATCHES_ROOT,
            folder
        )

        meta_path = os.path.join(
            folder_path,
            "metadata.json"
        )

        if (
            os.path.isdir(folder_path)
            and os.path.exists(meta_path)
        ):

            try:

                with open(meta_path) as f:

                    data = json.load(f)

                    header = data.get(
                        "header",
                        {}
                    )

                    batches.append({

                        "batch_name": folder,

                        "created_at":
                            folder.replace(
                                "batch_",
                                ""
                            ),

                        "total_images":
                            header.get(
                                "total_images",
                                0
                            ),

                        "passed":
                            header.get(
                                "passed",
                                0
                            ),

                        "failed":
                            header.get(
                                "failed",
                                0
                            ),

                        "batch_accuracy":
                            header.get(
                                "batch_accuracy",
                                0
                            )
                    })

            except Exception as e:

                print(
                    f"Error reading "
                    f"{meta_path}: {e}"
                )

    return batches
# -----------------------------------------------
# 🌐 REST: Get per-image results for one batch
# -----------------------------------------------
@app.get("/batches/{batch_name}")
def get_batch_results(batch_name: str):

    metadata_path = os.path.join(
        BATCHES_ROOT,
        batch_name,
        "metadata.json"
    )

    if not os.path.exists(metadata_path):

        return {
            "error": "Batch not found"
        }

    with open(metadata_path) as f:

        return json.load(f)

# -----------------------------------------------
# 🌐 REST: Serve annotated image for eye-icon preview
# -----------------------------------------------
@app.get("/batches/{batch_name}/image/{filename}")
def get_batch_image(batch_name: str, filename: str):
    # Remove the "images" subfolder from path to match ai_worker.py output
    img_path = os.path.join(BATCHES_ROOT, batch_name, filename) 
    if not os.path.exists(img_path):
        return {"error": "Image not found"}
    return FileResponse(img_path, media_type="image/jpg")

# -----------------------------------------------
# 🔌 WebSocket: Live stream + batch saving
# -----------------------------------------------
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()

    consumer = Consumer({
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'frontend-bridge-group',
        'auto.offset.reset': 'earliest'
    })
    consumer.subscribe(['inspection-results'])
    print("🟢 WebSocket Bridge Running...")

    # ---- Batch state ----
    current_batch_path: Optional[str] = None
    current_batch_results: list = []
    last_message_time: float = 0.0
    
    # I reduced this to 3 seconds so you don't have to wait as long for it to save!
    BATCH_IDLE_TIMEOUT = 3.0  

    try:
        while True:
            # 1. Evaluate Idle Timeout FIRST (regardless of Kafka state)
            now = asyncio.get_event_loop().time()
            if (
                current_batch_path is not None
                and last_message_time > 0
                and (now - last_message_time) >= BATCH_IDLE_TIMEOUT
            ):
                close_batch(current_batch_path, current_batch_results)
                current_batch_path = None
                current_batch_results = []
                last_message_time = 0.0

            # 2. Poll Kafka
            msg = consumer.poll(0.1)

            if msg is None:
                await asyncio.sleep(0.1)
                continue
            
            # 3. Catch Kafka control messages (like PARTITION_EOF)
            if msg.error():
                continue

            # 4. Process real messages
            data = json.loads(msg.value().decode('utf-8'))

            # ── Start a new batch if none is active ──
            if current_batch_path is None:
                current_batch_path = create_batch_folder()
                print(f"📁 New batch started: {os.path.basename(current_batch_path)}")

            # Update the timer because we received a valid image
            last_message_time = asyncio.get_event_loop().time()

            # ── Save annotated image to disk ──
            saved_filename = ""
            if data.get("image") and data.get("filename"):
                saved_filename = save_annotated_image(
                    current_batch_path,
                    data["filename"],
                    data["image"]
                )

            # ── Store result ──
            result_entry = {**data, "batch_name": os.path.basename(current_batch_path), "saved_image": saved_filename}
            current_batch_results.append(result_entry)

            # ── Forward full payload to frontend ──
            await websocket.send_json(data)

    except Exception as e:
        print(f"WebSocket Error: {e}")

    finally:
        # Save whatever is left on disconnect
        if current_batch_path and current_batch_results:
            close_batch(current_batch_path, current_batch_results)
        consumer.close()
print("\nREGISTERED ROUTES:")

for route in app.routes:
    print(route.path)