# from confluent_kafka import Producer
# import os
# import cv2
# import json
# import base64
# import time

# # -------------------------------
# # 1. Kafka Producer
# # -------------------------------
# producer = Producer({
#     'bootstrap.servers': 'localhost:9092'
# })

# # -------------------------------
# # 2. Image Folder
# # -------------------------------
# image_folder = r"C:\Users\BisaiSantoshKumar(Qu\Downloads\pillproject\pillproject\images"

# image_files = [f for f in os.listdir(image_folder) if f.endswith((".jpg", ".png"))]

# print(f"🟢 Found {len(image_files)} images")
# print("🟢 Producer started...")

# # -------------------------------
# # 3. Send images one by one
# # -------------------------------
# for img_name in image_files:
#     img_path = os.path.join(image_folder, img_name)

#     img = cv2.imread(img_path)

#     if img is None:
#         print(f"❌ Failed to load {img_name}")
#         continue

#     # Encode image
#     _, buffer = cv2.imencode('.jpg', img)
#     img_base64 = base64.b64encode(buffer).decode('utf-8')

#     data = {
#         "image": img_base64,
#         "filename": img_name
#     }

#     # Send to Kafka
#     producer.produce(
#         'raw-camera-frames',
#         json.dumps(data).encode('utf-8')
#     )

#     producer.flush()

#     print(f"📤 Sent: {img_name}")

#     time.sleep(0.5)  # simulate real-time flow

# print("✅ All images sent")

from confluent_kafka import Producer
import os
import cv2
import json
import base64
import time
from datetime import datetime
 
# -------------------------------
# 📁 BASE DIRECTORY
# -------------------------------
BASE_DIR = os.path.dirname(
    os.path.abspath(__file__)
)
 
print(f"\n📂 BASE DIR: {BASE_DIR}")
 
# -------------------------------
# 🟡 KAFKA PRODUCER
# -------------------------------
producer = Producer({
    'bootstrap.servers': 'localhost:9092'
})
 
# -------------------------------
# 📁 IMAGE FOLDER
# -------------------------------
IMAGE_FOLDER = os.path.join(
    BASE_DIR,
    "images"
)
 
print(f"📂 IMAGE FOLDER: {IMAGE_FOLDER}")
 
# -------------------------------
# 📂 CHECK FOLDER
# -------------------------------
if not os.path.exists(IMAGE_FOLDER):
 
    print(
        f"❌ Folder Not Found: "
        f"{IMAGE_FOLDER}"
    )
 
    exit()
 
# -------------------------------
# 🖼️ GET IMAGES
# -------------------------------
image_files = [
 
    f for f in os.listdir(IMAGE_FOLDER)
 
    if f.lower().endswith(
        (
            ".jpg",
            ".jpeg",
            ".png"
        )
    )
]
 
if len(image_files) == 0:
 
    print("❌ No Images Found")
 
    exit()
 
print(
    f"\n🟢 Found "
    f"{len(image_files)} images"
)
 
print("🟢 Producer Started...")
 
# -------------------------------
# 🔁 SEND IMAGES
# -------------------------------
for index, img_name in enumerate(
    image_files,
    start=1
):
 
    img_path = os.path.join(
        IMAGE_FOLDER,
        img_name
    )
 
    print(
        f"\n📥 [{index}/{len(image_files)}] "
        f"Reading: {img_name}"
    )
 
    img = cv2.imread(img_path)
 
    if img is None:
 
        print(
            f"❌ Failed To Load: "
            f"{img_name}"
        )
 
        continue
 
    success, buffer = cv2.imencode(
        '.jpg',
        img
    )
 
    if not success:
 
        print(
            f"❌ Failed To Encode: "
            f"{img_name}"
        )
 
        continue
 
    img_base64 = base64.b64encode(
        buffer
    ).decode('utf-8')
 
    timestamp = datetime.now().strftime(
        "%Y%m%d_%H%M%S_%f"
    )
 
    filename = (
        f"{timestamp}_{img_name}"
    )
 
    data = {
 
        "image":
            img_base64,
 
        "filename":
            filename,
 
        "original_filename":
            img_name,
 
        "device_id":
            "Image_Folder_Producer",
 
        "sent_time":
            str(datetime.now())
    }
 
    producer.produce(
        'raw-camera-frames',
        json.dumps(data).encode('utf-8')
    )
 
    producer.poll(0)
 
    print(
        f"📤 Sent To Kafka: "
        f"{filename}"
    )
 
    time.sleep(0.5)
 
producer.flush()
 
print(
    "\n✅ All Images Sent Successfully"
)
 