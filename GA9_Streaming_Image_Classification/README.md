# GA9 — Real-Time Image Classification with Spark Structured Streaming

Week 10 Graded Assignment 9: converts the batch image-classification notebook
(MobileNetV2 on flower_photos) into a real-time streaming pipeline on GCP Dataproc.

## Architecture
producer.py --> Kafka topic `images` --> Spark Structured Streaming
(stream_classify.py: MobileNetV2 pandas-UDF) --> predictions to console + GCS CSV

- Streaming source: Apache Kafka (KRaft mode) on the Dataproc master
- Model: pretrained MobileNetV2 (torchvision), ImageNet preprocessing
- Inference: SCALAR_ITER pandas UDF (same as the batch notebook)
- Sinks: console (live) + GCS CSV (gs://<bucket>/predictions)

## Files
- stream_classify.py : Spark Structured Streaming consumer + classifier
- producer.py        : streams flower images into Kafka (1 every 2s)

## Run (GCP Dataproc single-node, image 2.2 / Spark 3.5.3)
1. Start Kafka (KRaft) on master, create topic `images`
2. spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
     --conf spark.executorEnv.TORCH_HOME=/tmp/torch \
     stream_classify.py gs://<bucket>
3. In another shell: python producer.py

Dataset: TensorFlow flower_photos (daisy, dandelion, roses, sunflowers, tulips).
