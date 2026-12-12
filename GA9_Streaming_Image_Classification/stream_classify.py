import io, json, sys, urllib.request
import pandas as pd
import torch
from torch.utils.data import Dataset, DataLoader
from torchvision import models, transforms
from PIL import Image
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, pandas_udf, PandasUDFType

BUCKET = sys.argv[1] if len(sys.argv) > 1 else None

spark = SparkSession.builder.appName("GA9-StreamingImageClassification").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")

# Same ImageNet label map Keras decode_predictions uses: idx -> [wnid, name]
CLASS_INDEX_URL = "https://storage.googleapis.com/download.tensorflow.org/data/imagenet_class_index.json"
with urllib.request.urlopen(CLASS_INDEX_URL) as r:
    CLASS_INDEX = json.load(r)

class ImageNetDataset(Dataset):
    def __init__(self, contents):
        self.contents = contents
    def __len__(self):
        return len(self.contents)
    def __getitem__(self, i):
        image = Image.open(io.BytesIO(self.contents[i])).convert("RGB")
        t = transforms.Compose([
            transforms.Resize(256), transforms.CenterCrop(224), transforms.ToTensor(),
            transforms.Normalize(mean=[0.485,0.456,0.406], std=[0.229,0.224,0.225])])
        return t(image)

def imagenet_model_udf(model_fn):
    def predict(content_iter):
        model = model_fn(); model.eval()
        for content_series in content_iter:
            ds = ImageNetDataset(list(content_series))
            loader = DataLoader(ds, batch_size=64)
            rows = []
            with torch.no_grad():
                for batch in loader:
                    probs = torch.nn.functional.softmax(model(batch), dim=1).numpy()
                    for p in probs:
                        idx = int(p.argmax()); wnid, name = CLASS_INDEX[str(idx)]
                        rows.append((wnid, name, float(p[idx])))
            yield pd.DataFrame(rows, columns=["class","desc","score"])
    return pandas_udf("class string, desc string, score float", PandasUDFType.SCALAR_ITER)(predict)

mobilenet_udf = imagenet_model_udf(
    lambda: models.mobilenet_v2(weights=models.MobileNet_V2_Weights.IMAGENET1K_V1))

# ---- Streaming source: Kafka ----
df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "images")
      .option("startingOffsets", "latest")
      .option("maxOffsetsPerTrigger", "20").load())

images = df.select(col("key").cast("string").alias("filename"), col("value").alias("content"))
preds  = images.withColumn("p", mobilenet_udf(col("content")))
out    = preds.select("filename", col("p.desc").alias("prediction"), col("p.score").alias("score"))

def write_batch(bdf, epoch_id):
    print("==== micro-batch", epoch_id, "====")
    bdf.show(truncate=False)
    if BUCKET:
        bdf.write.mode("append").option("header", True).csv(BUCKET + "/predictions")

q = out.writeStream.foreachBatch(write_batch).outputMode("append").start()
q.awaitTermination()
