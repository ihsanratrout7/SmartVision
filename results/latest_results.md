# SmartVision – Latest Verified Results

This document records the latest documented results. Older logs in this folder are historical and are not used as results for the current run.

## 1. Video Processing and Event Extraction

| Metric | Result |
|---|---:|
| Detection events extracted | 242,628 |
| Tracking IDs observed | 3,052 |
| Frames with detections | 20,700 |
| Average detection confidence | 54.58% |
| Event file size | Approximately 44 MB |

These are detection-event statistics. Tracking IDs are not necessarily distinct real-world objects. The 20,700 value represents frames with detections, not total video frames.

## 2. Kafka Replay

| Metric | Result |
|---|---:|
| Messages published | 242,628 |
| Average publishing rate | 99.99 events/second |
| Elapsed time | 2,426.43 seconds (40 min 26 sec) |

Partition distribution:

| Partition | Messages |
|---|---:|
| 0 | 81,446 |
| 1 | 92,121 |
| 2 | 69,061 |

## 3. Spark Processing Verification

The latest recorded checkpoint offsets for both Spark queries matched the Kafka topic end offsets:

| Partition | End offset |
|---|---:|
| 0 | 84,687 |
| 1 | 97,556 |
| 2 | 73,563 |

This confirms that both queries caught up with the available Kafka offsets when checked. The topic also contained messages from earlier tests, so these offsets are not counts for the latest replay alone.

## 4. Dynamic Rate Control

A separate test used 500 events. The producer started at 100 events/second. The dashboard changed the configured rate to 50 events/second through MongoDB during execution.

| Metric | Result |
|---|---:|
| Messages sent | 500 |
| Actual average rate | 50 events/second |
| Elapsed time | Approximately 10 seconds |

This verifies runtime rate control through the dashboard and MongoDB.

## 5. Dashboard Snapshot

The dashboard displayed these cumulative MongoDB values:

| Metric | Value |
|---|---:|
| Total alerts | 3,244 |
| Unique alert keys | 3,244 |
| Stored time windows | 904 |
| Average confidence | 42.06% |

These values may include earlier experiments and must not be attributed solely to the latest replay. Unique alert keys represent distinct device/clip/loop/tracking ID combinations, not necessarily distinct real-world objects.

## 6. Measurements Still Required

The following results have not yet been established and must not be presented as measured:

- Bloom-filter false-positive rate versus an exact baseline.
- Bloom-filter memory usage and processing time.
- End-to-end latency under multiple input rates.
- Controlled throughput comparison at two or three input rates.

## 7. Limitations

- The system processes events replayed from recorded video; it is not a deployed live-camera navigation system.
- The Bloom filter is in-memory and resets when Spark restarts.
- Exact duplicate removal using dropDuplicates is limited to each micro-batch.
- MongoDB deterministic IDs and upserts provide an additional persistence-level safeguard, but do not make the Bloom filter persistent.
