# SmartVision - Project Progress

Last updated: 2026-12-20

## Project
SmartVision: A Real-Time Streaming System for Visually Impaired People.

## Environment
- OS: Windows 10 + WSL2 Ubuntu
- Python: 3.14.4
- Java: OpenJDK 17.0.21
- Spark: 3.5.3
- Scala: 2.12.18
- GPU: NVIDIA GTX 1650 SUPER
- Docker and Docker Compose

## Implemented Components
1. YOLO11n object detection.
2. ByteTrack object tracking.
3. Video event extraction using Python and OpenCV.
4. Kafka producer with configurable event publishing rate.
5. Kafka topic: smartvision-events (3 partitions).
6. Spark Structured Streaming application.
7. Event-time windows with watermarking.
8. Bloom-filter-based alert filtering.
9. MongoDB storage for alerts and window counts.
10. Streamlit dashboard with system statistics.
11. MongoDB analytics queries.

## Verified Processing Results
- 242,628 detection events generated.
- 3,052 tracking IDs observed.
- 20,700 frames containing detections.
- Average detection confidence: 54.58%.
- 242,628 Kafka messages published.
- Average publishing rate: approximately 100 events/second.
- Dynamic producer rate control verified at 50 events/second.
- Both Spark queries caught up with the available Kafka offsets.

## Streaming Configuration
- Kafka partitions: 3
- Maximum offsets per trigger: 200
- Window duration: 10 seconds
- Slide duration: 5 seconds
- Watermark: 2 minutes
- Window output mode: Update

## Limitations
- This is a prototype that processes recorded video, not a deployed live-camera navigation system.
- Tracking IDs do not necessarily represent distinct real-world objects.
- The Bloom filter is maintained in memory and resets when Spark restarts.
- Exact duplicate removal is limited to each micro-batch.
- Bloom-filter false-positive rate, memory usage, and processing time have not yet been measured against an exact baseline.
- End-to-end latency and controlled performance comparisons at multiple input rates remain to be evaluated.
- The system has not been evaluated with visually impaired participants.

## Remaining Submission Tasks
- Finalize the ACM demo paper.
- Complete the remaining performance measurements.
- Verify reproducibility instructions.
- Prepare screenshots and demonstration scenarios.
- Record a demonstration video (maximum 5 minutes).
- Publish the source code repository.
- Prepare for the live demonstration.
