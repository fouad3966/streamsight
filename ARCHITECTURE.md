# Architecture

## Overview

```mermaid
flowchart LR
    video[Video file] --> producer[Producer<br/>OpenCV + YOLO11n]
    producer -->|JSON events| topic[(Kafka topic<br/>detections)]
    topic --> parse[Parse and check]
    subgraph spark [Spark Structured Streaming]
        parse -->|valid| dedup[Remove duplicates<br/>5 s watermark]
        dedup --> zone[Match people to zones]
        zone --> frame[Count people<br/>per frame]
        frame --> window[Average and peak<br/>per 10 s window]
    end
    window -->|upsert| metrics[(PostgreSQL<br/>zone_metrics)]
    parse -->|invalid + reason| rejected[(PostgreSQL<br/>rejected_events)]
    metrics --> dashboard[Streamlit dashboard]
    rejected --> dashboard
```

## Data flow

1. **Producer.** Reads every second frame of the video and runs YOLO. It sends one `frame` event, then one `detection` event per person. Event time is the start time plus the position in the video.
2. **Kafka.** Keeps the events in the topic `detections` (3 partitions). The key is the camera id, so the events of one camera stay in order.
3. **Spark.** Every 2 seconds it reads new events and:
   1. parses and checks them; bad ones go to `rejected_events`
   2. drops ids it has already seen
   3. finds the zones that contain each person's feet
   4. counts people per frame and zone
   5. computes average, peak and crowding per window
4. **PostgreSQL.** One row per camera, zone and window.
5. **Dashboard.** Reads PostgreSQL every 5 seconds. It never talks to Spark or Kafka.

## Event schema

One JSON object per Kafka message, defined in `events.py`.

| Field | Type | Notes |
|---|---|---|
| `schema_version` | integer | Now 1. Other versions are rejected, not guessed |
| `kind` | string | `frame` or `detection` |
| `event_id` | string | `camera/session/frame/number`, the same each time the event is sent |
| `camera_id` | string | Also the Kafka key |
| `session_id` | string | Start time of the producer. Separates two runs |
| `frame_index` | integer | Position in the video; keeps growing when it loops |
| `event_time` | string | ISO 8601, UTC, milliseconds |
| `label`, `confidence` | string, number | Only for `detection` |
| `box` | object | `x1, y1, x2, y2` from 0 to 1. Only for `detection` |

```json
{"schema_version":1,"kind":"detection","event_id":"cam-1/20260101T000000000000Z/12/0",
 "camera_id":"cam-1","session_id":"20260101T000000000000Z","frame_index":12,
 "event_time":"2026-01-01T00:00:01.200Z","label":"person","confidence":0.86,
 "box":{"x1":0.64,"y1":0.26,"x2":0.67,"y2":0.38}}
```

## Design choices

| Choice | Reason | Rejected alternative |
|---|---|---|
| **A `frame` event for every frame** | An empty frame has no detections. Without this event it would be invisible, and averages would be too high. It also separates "nobody is there" from "the camera is off" | Only detection events |
| **Two aggregations: per frame, then per window** | The peak is a maximum over frames, so frames must be counted first | One aggregation that counts detections per window: it gives a total, not a peak |
| **Event time with a 5 s watermark** | The same video gives the same result at any processing speed | Processing time: simpler, but results change with the load |
| **Append mode: each window is written once, when finished** | An alert never changes afterwards | Update mode: faster first numbers, but they change, and Spark does not support it for two chained aggregations |
| **Crowding uses the average, not the peak** | One wrong box in one frame must not raise an alert | Peak: reacts to detector noise |
| **Feet (bottom centre of the box) decide the zone** | Zones are drawn on the ground | Centre of the box: puts tall or near people in the zone behind them |
| **Zone test as Spark column expressions** | Runs inside the JVM and can be optimised by Spark | Python UDF: sends every row to a Python process and back |
| **Logic in pure functions, Kafka in a thin layer** | The logic can be tested with files, without a broker | One script that does everything |
| **PostgreSQL** | Atomic upserts on a key, SQL for the dashboard, several clients at once | SQLite: hard to share between containers. Parquet files: no simple upsert |
| **JSON** | Easy to read and debug. Enough at this volume | Avro with a schema registry: smaller and safer to change, but one more service to run |
| **Three small images** | The dashboard does not need PyTorch or Java | One large image |

## When things go wrong

| Problem | What happens | Where it is tested |
|---|---|---|
| The producer sends an event twice | The id is the same, so Spark drops the copy (`dropDuplicatesWithinWatermark`) | `test_duplicates_are_counted_once` |
| An event is a little late | It counts, as long as it is after the watermark | `test_out_of_order_events_...` |
| An event is very late | It is dropped. A finished window never changes | `test_late_event_...` |
| A message is broken | It is stored in `rejected_events` with the reason. The stream goes on | `test_bad_messages_...` |
| An event is dated in the future | It is rejected. Otherwise it would move the watermark forward, and all normal events would be dropped as late | `test_bad_messages_...` |
| Spark crashes | It restarts from its checkpoint and may run one batch again. The upsert makes that harmless | Manual test: killed in the middle of a batch |
| Kafka cannot be reached | The producer keeps trying for up to 5 minutes (the librdkafka default), then stops with an error. Compose restarts it with a new session | `test_undelivered_events_...` |
| PostgreSQL is down | The batch fails, the job stops, and Compose restarts it from the checkpoint | Not tested |
| The producer restarts | A new `session_id` keeps old and new frames apart | `test_restarted_producer_...` |

**Delivery guarantee.** Between Kafka and PostgreSQL, a batch may be processed more than once. Because each window has one key, the final table is the same as if it had been processed once. This is "at least once, with idempotent writes".

**A detail about late events.** Spark closes windows with the newest watermark, but filters late events with the watermark of the batch before. So an event can be accepted one batch later than the 5 seconds suggest. The window is still written only once, and the accepted event is in it.

## Delay

A result appears after the window ends, plus the 5-second watermark, plus the time of several micro-batches, because each chained step needs the watermark to move on. In a live run on 2 CPU cores, shared with YOLO and with files in place of Kafka, this was 23 to 31 seconds after the end of the window. Most of it is batch time (2 to 3 seconds each), so more CPU would help. A shorter window or watermark gives faster results, but noisier averages or more dropped events.

## How it would scale

These are design ideas. None of them has been tested.

- **More cameras:** start one producer per camera, each with its own `camera_id`. Detection uses far more CPU than the rest, so this is the first limit. A GPU or a batch of frames per call would come next.
- **More events:** add partitions to the topic and run Spark on a cluster. The state is divided by camera and zone.
- **One watermark for all cameras:** Spark takes the newest event time over all partitions. A camera whose clock or network is slow would lose events. Fixes: a longer watermark, or one query per group of cameras.
- **One key per camera:** a very busy camera cannot use more than one partition.
- **Long history:** divide `zone_metrics` by day and delete old parts.
- **Production:** three or more brokers, encryption and login on Kafka, a schema registry, and monitoring of consumer lag and of the number of rejected events.
