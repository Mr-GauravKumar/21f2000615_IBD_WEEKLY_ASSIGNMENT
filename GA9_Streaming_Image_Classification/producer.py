import time, glob, os
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers="localhost:9092", max_request_size=5000000)

files = []
for cls in ["daisy", "roses", "tulips", "sunflowers", "dandelion"]:
    files += sorted(glob.glob(f"/tmp/flower_photos/{cls}/*.jpg"))[:4]

print("Streaming", len(files), "images into topic 'images' ...")
for f in files:
    with open(f, "rb") as fh:
        data = fh.read()
    producer.send("images", key=os.path.basename(f).encode(), value=data)
    producer.flush()
    print("sent:", os.path.basename(f), "(", len(data), "bytes )")
    time.sleep(2)
print("DONE")
