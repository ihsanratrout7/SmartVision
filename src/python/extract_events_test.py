import json
from datetime import datetime, timezone, timedelta
from pathlib import Path

import cv2
from ultralytics import YOLO

BASE_DIR = Path(__file__).resolve().parents[2]
VIDEO_PATH = BASE_DIR / "data/raw/video_0013_test.mp4"
OUTPUT_PATH = BASE_DIR / "data/processed/events_pie_test.jsonl"
MODEL_PATH = BASE_DIR / "yolo11n.pt"

DEVICE_ID = "camera_01"
CLIP_ID = VIDEO_PATH.stem


def main():
    if not VIDEO_PATH.exists():
        raise FileNotFoundError(f"Video not found: {VIDEO_PATH}")

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    cap = cv2.VideoCapture(str(VIDEO_PATH))
    fps = cap.get(cv2.CAP_PROP_FPS)
    cap.release()

    if not fps or fps <= 0:
        fps = 30.0

    start_time = datetime.now(timezone.utc)
    model = YOLO(str(MODEL_PATH))
    total_events = 0

    print("Starting object detection and tracking...")
    print(f"Clip ID: {CLIP_ID}")

    with OUTPUT_PATH.open("w", encoding="utf-8") as output_file:
        results = model.track(
            source=str(VIDEO_PATH),
            tracker="bytetrack.yaml",
            device=0,
            stream=True,
            persist=True,
            verbose=False
        )

        for frame_id, result in enumerate(results):
            if result.boxes is None or result.boxes.id is None:
                continue

            tracking_ids = result.boxes.id.int().cpu().tolist()
            classes = result.boxes.cls.int().cpu().tolist()
            confidences = result.boxes.conf.cpu().tolist()

            event_time = (
                start_time + timedelta(seconds=frame_id / fps)
            ).isoformat(timespec="milliseconds").replace("+00:00", "Z")

            for tracking_id, class_id, confidence in zip(
                tracking_ids, classes, confidences
            ):
                event = {
                    "device_id": DEVICE_ID,
                    "clip_id": CLIP_ID,
                    "tracking_id": tracking_id,
                    "object_class": model.names[class_id],
                    "confidence": round(float(confidence), 4),
                    "frame_id": frame_id,
                    "event_timestamp": event_time
                }

                output_file.write(json.dumps(event, ensure_ascii=False) + "\n")
                total_events += 1

                if total_events <= 5:
                    print(event)

    print("\nProcessing completed.")
    print(f"Total events: {total_events}")
    print(f"Output file: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()




