import cv2
import base64
import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# 0 is usually the built-in laptop cam, 1 or 2 is often an external USB cam
cap = cv2.VideoCapture(0) 

print("Live Stream Active... Press 'q' to stop.")

while True:
    ret, frame = cap.read()
    if not ret: break

    _, buffer = cv2.imencode('.jpg', frame)
    img_text = base64.b64encode(buffer).decode('utf-8')

    data = {"image": img_text, "device_id": "Live_Factory_Cam_01"}
    producer.send('raw-camera-frames', value=data)
    
    cv2.imshow('Live Feed', frame)
    if cv2.waitKey(1) & 0xFF == ord('q'): break

cap.release()
cv2.destroyAllWindows()