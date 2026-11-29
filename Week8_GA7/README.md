# Week 8 - Graded Assignment 7
Kafka + Spark Structured Streaming pipeline on GCP.

## Architecture (each component on a separate resource)
- Kafka broker (KRaft, no ZooKeeper): GCE VM kafka-vm at 10.128.0.4:9092
- Producers P1 and P2: GCE VM producer-vm, two separate SSH sessions
- Spark Structured Streaming consumer: Dataproc cluster ga7-dataproc
- Input data, code and jars: GCS bucket

## Files
- gen_data.py : generates the input file (1200 transaction rows)
- input_data.csv : input file uploaded to GCS (>= 1000 rows)
- producer.py : Kafka producer, emits batches of 10 records with a 10 second gap, stops after 1000 records
- consumer.py : Spark Structured Streaming consumer, 5 second trigger, prints row count per 10 second window with per-producer breakdown

## Run
Kafka VM: bin/kafka-server-start.sh config/kraft/server.properties
Topic: bin/kafka-topics.sh --create --topic txn-topic --bootstrap-server 10.128.0.4:9092 --partitions 3 --replication-factor 1
Producer VM window 1: python3 producer.py P1
Producer VM window 2: python3 producer.py P2
Dataproc: gcloud dataproc jobs submit pyspark gs://BUCKET/code/consumer.py --cluster=ga7-dataproc --region=us-central1 --jars=gs://BUCKET/jars/spark-sql-kafka-0-10_2.12-3.5.1.jar,gs://BUCKET/jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar,gs://BUCKET/jars/kafka-clients-3.4.1.jar,gs://BUCKET/jars/commons-pool2-2.11.1.jar

## Consumer output
Columns: window_start, window_end, rows_in_last_10s, from_P1, from_P2
Both from_P1 and from_P2 being non-zero proves both producers are being ingested.
