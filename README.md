# SmartVision

## A Real-Time Streaming System for Visually Impaired People

SmartVision is an academic prototype that processes recorded street video, detects and tracks objects, and sends detection events through Kafka to Spark Structured Streaming. Results are stored in MongoDB and displayed using Streamlit.

## System Architecture

Recorded Video → YOLO11n → ByteTrack → Kafka → Spark → MongoDB → Streamlit Dashboard

## Technologies

- Python and OpenCV
- YOLO11n and ByteTrack
- Apache Kafka
- Apache Spark Structured Streaming
- Scala
- MongoDB
- Streamlit

## Current Results

- 242,628 detection events.
- 3,052 tracking IDs.
- 20,700 frames containing detections.
- Average detection confidence: 54.58%.
- Kafka publishing rate: approximately 100 events per second.

## Limitations

- The prototype processes recorded video, not live camera streams.
- Tracking IDs do not necessarily represent distinct real-world objects.
- The Bloom filter is maintained in memory and resets when Spark restarts.
- The system has not been evaluated with visually impaired participants.

## Acknowledgment

AI tools were used to assist with parts of the project development and documentation.
