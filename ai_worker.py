from confluent_kafka import Consumer, Producer
import json
import base64
import numpy as np
import cv2
from ultralytics import YOLO
import uuid
from datetime import datetime

# -------------------------------
# 🔧 CONFIGURATION
# -------------------------------
KAFKA_BROKER = "localhost:9092"

# -------------------------------
# 🤖 LOAD YOLO MODEL
# -------------------------------
model = YOLO("best.pt")

print("🧠 Model Classes:", model.names)

# -------------------------------
# 🟡 KAFKA CONSUMER
# -------------------------------
consumer = Consumer({
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'ai-worker-group',
    'auto.offset.reset': 'latest',
    'enable.auto.commit': False
})

consumer.subscribe(['raw-camera-frames'])

# -------------------------------
# 🟡 KAFKA PRODUCER
# -------------------------------
producer = Producer({
    'bootstrap.servers': KAFKA_BROKER
})

print("🟢 AI Worker Running...")

# -------------------------------
# 🔁 MAIN LOOP
# -------------------------------
try:
    total_strips = 0
    while True:

        msg = consumer.poll(1.0)

        # No message
        if msg is None:
            continue

        # Kafka error
        if msg.error():
            print("❌ Kafka Error:", msg.error())
            continue

        # -------------------------------
        # 📦 READ MESSAGE
        # -------------------------------
        data = json.loads(msg.value().decode('utf-8'))

        filename = data.get(
            "filename",
            f"{uuid.uuid4()}.jpg"
        )

        print(f"\n📥 Processing: {filename}")

        # -------------------------------
        # 🖼️ DECODE IMAGE
        # -------------------------------
        try:
            img_bytes = base64.b64decode(data["image"])

            np_arr = np.frombuffer(
                img_bytes,
                np.uint8
            )

            img = cv2.imdecode(
                np_arr,
                cv2.IMREAD_COLOR
            )

        except Exception as e:
            print("❌ Image Decode Error:", e)
            continue

        if img is None:
            print("❌ Invalid image")
            continue

        # -------------------------------
        # 🤖 RUN YOLO MODEL
        # -------------------------------
        results = model(img, verbose=False)[0]

        # -------------------------------
        # 📊 ANALYSIS VARIABLES
        # -------------------------------
        total_pills = 0
        good_pills = 0
        defective_pills = 0

        confidence_scores = []

        # -------------------------------
        # 🔍 ANALYZE DETECTIONS
        # -------------------------------
        for box in results.boxes:

            cls = int(box.cls[0])

            conf = float(box.conf[0])

            # --------------------------------
            # CLASS 0 = Defective Pill
            # --------------------------------
            if cls == 0:

                defective_pills += 1

                total_pills += 1

                confidence_scores.append(
                    round(conf, 2)
                )

            # --------------------------------
            # CLASS 1 = Good Pill
            # --------------------------------
            elif cls == 1:

                good_pills += 1

                total_pills += 1

                confidence_scores.append(
                    round(conf, 2)
                )

            # --------------------------------
            # CLASS 2 = Blister Strip
            # --------------------------------
            elif cls == 2:

                total_strips += 1
            # -------------------------------
        # 🎯 FINAL DECISION
        # -------------------------------
        is_perfect = defective_pills == 0

        defect_percentage = (
            (defective_pills / total_pills) * 100
            if total_pills > 0 else 0
        )

        total_strips = 1

        # -------------------------------
        # 🖥️ CONSOLE LOGS
        # -------------------------------
        print("\n" + "=" * 55)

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

        print(
            f"🕒 INSPECTION TIME   : "
            f"{datetime.now()}"
        )

        if is_perfect:
            print("\n✅ FINAL STATUS: ACCEPTED")
        else:
            print("\n❌ FINAL STATUS: REJECTED")

        print("=" * 55)

        # -------------------------------
        # 📤 SEND RESULT TO KAFKA
        # -------------------------------
        output = {

            "status":
                "ACCEPTED"
                if is_perfect
                else "REJECTED",

            "filename": filename,

            "image": data["image"],

            "total_pills": total_pills,

            "good_pills": good_pills,

            "defective_pills": defective_pills,

            "total_strips": total_strips,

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

        producer.flush()

        # Commit offset
        consumer.commit(msg)

# -------------------------------
# 🛑 STOP
# -------------------------------
except KeyboardInterrupt:
    print("\n🛑 Stopping AI Worker...")

finally:
    consumer.close()