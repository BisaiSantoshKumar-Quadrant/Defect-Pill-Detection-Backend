from confluent_kafka import Producer
import os
import cv2
import json
import base64
import time

# -------------------------------
# 1. Kafka Producer
# -------------------------------
producer = Producer({
    'bootstrap.servers': 'localhost:9092'
})

# -------------------------------
# 2. Image Folder
# -------------------------------
image_folder = r"C:\Users\BisaiSantoshKumar(Qu\Downloads\pillproject\pillproject\images"

image_files = [f for f in os.listdir(image_folder) if f.endswith((".jpg", ".png"))]

print(f"🟢 Found {len(image_files)} images")
print("🟢 Producer started...")

# -------------------------------
# 3. Send images one by one
# -------------------------------
for img_name in image_files:
    img_path = os.path.join(image_folder, img_name)

    img = cv2.imread(img_path)

    if img is None:
        print(f"❌ Failed to load {img_name}")
        continue

    # Encode image
    _, buffer = cv2.imencode('.jpg', img)
    img_base64 = base64.b64encode(buffer).decode('utf-8')

    data = {
        "image": img_base64,
        "filename": img_name
    }

    # Send to Kafka
    producer.produce(
        'raw-camera-frames',
        json.dumps(data).encode('utf-8')
    )

    producer.flush()

    print(f"📤 Sent: {img_name}")

    time.sleep(0.5)  # simulate real-time flow

print("✅ All images sent")