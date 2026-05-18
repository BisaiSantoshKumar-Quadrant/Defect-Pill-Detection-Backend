# from confluent_kafka import Consumer, Producer
# import json
# import base64
# import numpy as np
# import cv2
# from ultralytics import YOLO
# import uuid
# from datetime import datetime

# # -------------------------------
# # 🔧 CONFIGURATION
# # -------------------------------
# KAFKA_BROKER = "localhost:9092"

# # -------------------------------
# # 🤖 LOAD YOLO MODEL
# # -------------------------------
# model = YOLO("best.pt")

# print("🧠 Model Classes:", model.names)

# # -------------------------------
# # 🟡 KAFKA CONSUMER
# # -------------------------------
# consumer = Consumer({
#     'bootstrap.servers': KAFKA_BROKER,
#     'group.id': 'ai-worker-group',
#     'auto.offset.reset': 'latest',
#     'enable.auto.commit': False
# })

# consumer.subscribe(['raw-camera-frames'])

# # -------------------------------
# # 🟡 KAFKA PRODUCER
# # -------------------------------
# producer = Producer({
#     'bootstrap.servers': KAFKA_BROKER
# })

# print("🟢 AI Worker Running...")

# # -------------------------------
# # 🔁 MAIN LOOP
# # -------------------------------
# try:
#     total_strips = 0
#     while True:

#         msg = consumer.poll(1.0)

#         # No message
#         if msg is None:
#             continue

#         # Kafka error
#         if msg.error():
#             print("❌ Kafka Error:", msg.error())
#             continue

#         # -------------------------------
#         # 📦 READ MESSAGE
#         # -------------------------------
#         data = json.loads(msg.value().decode('utf-8'))

#         filename = data.get(
#             "filename",
#             f"{uuid.uuid4()}.jpg"
#         )

#         print(f"\n📥 Processing: {filename}")

#         # -------------------------------
#         # 🖼️ DECODE IMAGE
#         # -------------------------------
#         try:
#             img_bytes = base64.b64decode(data["image"])

#             np_arr = np.frombuffer(
#                 img_bytes,
#                 np.uint8
#             )

#             img = cv2.imdecode(
#                 np_arr,
#                 cv2.IMREAD_COLOR
#             )

#         except Exception as e:
#             print("❌ Image Decode Error:", e)
#             continue

#         if img is None:
#             print("❌ Invalid image")
#             continue

#         # -------------------------------
#         # 🤖 RUN YOLO MODEL
#         # -------------------------------
#         results = model(img, verbose=False)[0]

#         # -------------------------------
#         # 📊 ANALYSIS VARIABLES
#         # -------------------------------
#         total_pills = 0
#         good_pills = 0
#         defective_pills = 0

#         confidence_scores = []

#         # -------------------------------
#         # 🔍 ANALYZE DETECTIONS
#         # -------------------------------
#         for box in results.boxes:

#             cls = int(box.cls[0])

#             conf = float(box.conf[0])

#             # --------------------------------
#             # CLASS 0 = Defective Pill
#             # --------------------------------
#             if cls == 0:

#                 defective_pills += 1

#                 total_pills += 1

#                 confidence_scores.append(
#                     round(conf, 2)
#                 )

#             # --------------------------------
#             # CLASS 1 = Good Pill
#             # --------------------------------
#             elif cls == 1:

#                 good_pills += 1

#                 total_pills += 1

#                 confidence_scores.append(
#                     round(conf, 2)
#                 )

#             # --------------------------------
#             # CLASS 2 = Blister Strip
#             # --------------------------------
#             elif cls == 2:

#                 total_strips += 1
#             # -------------------------------
#         # 🎯 FINAL DECISION
#         # -------------------------------
#         is_perfect = defective_pills == 0

#         defect_percentage = (
#             (defective_pills / total_pills) * 100
#             if total_pills > 0 else 0
#         )

#         total_strips = 1

#         # -------------------------------
#         # 🖥️ CONSOLE LOGS
#         # -------------------------------
#         print("\n" + "=" * 55)

#         print(f"📄 FILE NAME         : {filename}")

#         print(f"📦 TOTAL STRIPS      : {total_strips}")

#         print(f"💊 TOTAL PILLS       : {total_pills}")

#         print(f"✅ GOOD PILLS        : {good_pills}")

#         print(f"❌ DEFECTIVE PILLS   : {defective_pills}")

#         print(
#             f"📊 DEFECT PERCENTAGE : "
#             f"{round(defect_percentage, 2)}%"
#         )

#         print(
#             f"🎯 CONFIDENCE SCORES : "
#             f"{confidence_scores}"
#         )

#         print(
#             f"🚨 DEFECT DETECTED   : "
#             f"{not is_perfect}"
#         )

#         print(
#             f"🕒 INSPECTION TIME   : "
#             f"{datetime.now()}"
#         )

#         if is_perfect:
#             print("\n✅ FINAL STATUS: ACCEPTED")
#         else:
#             print("\n❌ FINAL STATUS: REJECTED")

#         print("=" * 55)

#         # -------------------------------
#         # 📤 SEND RESULT TO KAFKA
#         # -------------------------------
#         output = {

#             "status":
#                 "ACCEPTED"
#                 if is_perfect
#                 else "REJECTED",

#             "filename": filename,

#             "image": data["image"],

#             "total_pills": total_pills,

#             "good_pills": good_pills,

#             "defective_pills": defective_pills,

#             "total_strips": total_strips,

#             "defect_percentage":
#                 round(defect_percentage, 2),

#             "defect_detected":
#                 not is_perfect,

#             "confidence_scores":
#                 confidence_scores,

#             "inspection_time":
#                 str(datetime.now())
#         }

#         producer.produce(
#             'inspection-results',
#             json.dumps(output).encode('utf-8')
#         )

#         producer.flush()

#         # Commit offset
#         consumer.commit(msg)

# # -------------------------------
# # 🛑 STOP
# # -------------------------------
# except KeyboardInterrupt:
#     print("\n🛑 Stopping AI Worker...")

# finally:
#     consumer.close()

from confluent_kafka import Consumer, Producer
import json
import base64
import numpy as np
import cv2
from ultralytics import YOLO
import uuid
from datetime import datetime
import os
 
# -------------------------------
# 🔧 CONFIGURATION
# -------------------------------
KAFKA_BROKER = "localhost:9092"
 
# -------------------------------
# 📁 BASE DIRECTORY
# -------------------------------
BASE_DIR = os.path.dirname(
    os.path.abspath(__file__)
)
 
print(f"\n📂 BASE DIR: {BASE_DIR}")
 
# -------------------------------
# 📁 MAIN OUTPUT FOLDER
# -------------------------------
DETECTED_FOLDER = os.path.join(
    BASE_DIR,
    "detected_images"
)
 
os.makedirs(
    DETECTED_FOLDER,
    exist_ok=True
)
 
# -------------------------------
# 🕒 SESSION FOLDER
# -------------------------------
session_timestamp = datetime.now().strftime(
    "%Y%m%d_%H%M%S"
)
 
SESSION_FOLDER = os.path.join(
    DETECTED_FOLDER,
    f"batch_{session_timestamp}"
)
 
os.makedirs(
    SESSION_FOLDER,
    exist_ok=True
)
 
print(f"\n✅ SESSION CREATED")
print(f"📂 SESSION: {SESSION_FOLDER}")
 
# -------------------------------
# 📄 METADATA FILE
# -------------------------------
metadata_file = os.path.join(
    SESSION_FOLDER,
    "metadata.json"
)
 
session_metadata = {
 
    "header": {
 
        "total_images": 0,
 
        "passed": 0,
 
        "failed": 0,
 
        "batch_accuracy": 0
    },
 
    "images": []
}
 
# -------------------------------
# 🤖 LOAD YOLO MODEL
# -------------------------------
model = YOLO("best.pt")
 
print("\n🧠 Model Classes:")
print(model.names)
 
# -------------------------------
# 🟡 KAFKA CONSUMER
# -------------------------------
consumer = Consumer({
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'ai-worker-group',
    'auto.offset.reset': 'latest',
    'enable.auto.commit': False
})
 
consumer.subscribe([
    'raw-camera-frames'
])
 
# -------------------------------
# 🟡 KAFKA PRODUCER
# -------------------------------
producer = Producer({
    'bootstrap.servers': KAFKA_BROKER
})
 
print("\n🟢 AI Worker Running...")
 
# -------------------------------
# 🔁 MAIN LOOP
# -------------------------------
try:
 
    while True:
 
        msg = consumer.poll(1.0)
 
        if msg is None:
            continue
 
        if msg.error():
 
            print(
                "❌ Kafka Error:",
                msg.error()
            )
 
            continue
 
        # -------------------------------
        # 📦 READ MESSAGE
        # -------------------------------
        data = json.loads(
            msg.value().decode('utf-8')
        )
 
        filename = data.get(
            "filename",
            f"{uuid.uuid4()}.jpg"
        )
 
        print(f"\n📥 Processing: {filename}")
 
        # -------------------------------
        # 🖼️ DECODE IMAGE
        # -------------------------------
        try:
 
            img_bytes = base64.b64decode(
                data["image"]
            )
 
            np_arr = np.frombuffer(
                img_bytes,
                np.uint8
            )
 
            img = cv2.imdecode(
                np_arr,
                cv2.IMREAD_COLOR
            )
 
        except Exception as e:
 
            print(
                "❌ Image Decode Error:",
                e
            )
 
            continue
 
        if img is None:
 
            print("❌ Invalid Image")
 
            continue
 
        # -------------------------------
        # 🤖 RUN YOLO
        # -------------------------------
        results = model(
            img,
            verbose=False
        )[0]
 
        # -------------------------------
        # 🖍️ DRAW DETECTIONS
        # -------------------------------
        annotated_img = results.plot()
 
        # -------------------------------
        # 📊 VARIABLES
        # -------------------------------
        total_pills = 0
        good_pills = 0
        defective_pills = 0
        confidence_scores = []
        total_strips = 0
 
        # -------------------------------
        # 🔍 ANALYZE DETECTIONS
        # -------------------------------
        for box in results.boxes:
 
            cls = int(box.cls[0])
 
            conf = float(box.conf[0])
 
            if cls == 0:
 
                defective_pills += 1
                total_pills += 1
 
                confidence_scores.append(
                    round(conf, 2)
                )
 
            elif cls == 1:
 
                good_pills += 1
                total_pills += 1
 
                confidence_scores.append(
                    round(conf, 2)
                )
 
            elif cls == 2:
 
                total_strips += 1
 
        if total_strips == 0:
            total_strips = 1
 
        # -------------------------------
        # 🎯 FINAL DECISION
        # -------------------------------
        is_perfect = (
            defective_pills == 0
        )
 
        defect_percentage = (
 
            (defective_pills / total_pills) * 100
 
            if total_pills > 0
 
            else 0
        )
 
        # -------------------------------
        # 🖥️ LOGS
        # -------------------------------
        print("\n" + "=" * 60)
 
        print(f"📄 FILE NAME         : {filename}")
 
        print(f"📦 TOTAL STRIPS      : {total_strips}")
 
        print(f"💊 TOTAL PILLS       : {total_pills}")
 
        print(f"✅ GOOD PILLS        : {good_pills}")
 
        print(f"❌ DEFECTIVE PILLS   : {defective_pills}")
 
        print(
            f"📊 DEFECT PERCENTAGE : "
            f"{round(defect_percentage, 2)}%"
        )
 
        print(
            f"🎯 CONFIDENCE SCORES : "
            f"{confidence_scores}"
        )
 
        print(
            f"🚨 DEFECT DETECTED   : "
            f"{not is_perfect}"
        )
 
        # -------------------------------
        # 💾 SAVE IMAGE
        # -------------------------------
        timestamp = datetime.now().strftime(
            "%Y%m%d_%H%M%S_%f"
        )
 
        original_filename = os.path.basename(
            filename
        )
 
        if not original_filename.lower().endswith(
            (".jpg", ".jpeg", ".png")
        ):
 
            original_filename += ".jpg"
 
        status_prefix = (
            "ACCEPTED"
            if is_perfect
            else "REJECTED"
        )
 
        save_filename = (
            f"{status_prefix}_{timestamp}_{original_filename}"
        )
 
        save_path = os.path.join(
            SESSION_FOLDER,
            save_filename
        )
 
        success = cv2.imwrite(
            save_path,
            annotated_img
        )
 
        if success:
 
            print(
                f"✅ IMAGE SAVED: "
                f"{save_path}"
            )
 
        else:
 
            print(
                f"❌ IMAGE SAVE FAILED: "
                f"{save_path}"
            )
 
        # -------------------------------
        # 📊 UPDATE METADATA
        # -------------------------------
        session_metadata["header"]["total_images"] += 1
 
        if is_perfect:
 
            session_metadata["header"]["passed"] += 1
 
        else:
 
            session_metadata["header"]["failed"] += 1
 
        total_images = (
            session_metadata["header"]["total_images"]
        )
 
        passed_images = (
            session_metadata["header"]["passed"]
        )
 
        batch_accuracy = (
 
            (passed_images / total_images) * 100
 
            if total_images > 0
 
            else 0
        )
 
        session_metadata["header"][
            "batch_accuracy"
        ] = round(batch_accuracy, 2)
 
        yield_percentage = (
 
            (good_pills / total_pills) * 100
 
            if total_pills > 0
 
            else 0
        )
 
        image_metadata = {
 
            "image_name":
                save_filename,
 
            "status":
                status_prefix,
 
            "processed_time":
                str(datetime.now()),
 
            "yield_percentage":
                round(yield_percentage, 2),
 
            "good_pills":
                good_pills,
 
            "defective_pills":
                defective_pills,
 
            "total_pills":
                total_pills,
 
            "defect_percentage":
                round(defect_percentage, 2)
        }
 
        session_metadata["images"].append(
            image_metadata
        )
 
        with open(
            metadata_file,
            "w"
        ) as f:
 
            json.dump(
                session_metadata,
                f,
                indent=4
            )
 
        print(
            f"📄 Metadata Updated"
        )
 
        # -------------------------------
        # 📤 SEND TO KAFKA
        # -------------------------------
        output = {
 
            "status":
                status_prefix,
 
            "filename":
                filename,
 
            "image":
                data["image"],
 
            "total_pills":
                total_pills,
 
            "good_pills":
                good_pills,
 
            "defective_pills":
                defective_pills,
 
            "total_strips":
                total_strips,
 
            "defect_percentage":
                round(defect_percentage, 2),
 
            "defect_detected":
                not is_perfect,
 
            "confidence_scores":
                confidence_scores,
 
            "inspection_time":
                str(datetime.now())
        }
 
        producer.produce(
            'inspection-results',
            json.dumps(output).encode('utf-8')
        )
 
        producer.poll(0)
 
        consumer.commit(msg)
 
except KeyboardInterrupt:
 
    print("\n🛑 Stopping AI Worker...")
 
finally:
 
    producer.flush()
 
    consumer.close()
 
    print("\n🔴 AI Worker Stopped")
 