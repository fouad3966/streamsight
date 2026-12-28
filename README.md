# streamsight

[![CI](https://github.com/fouad3966/streamsight/actions/workflows/ci.yml/badge.svg)](https://github.com/fouad3966/streamsight/actions/workflows/ci.yml)

Counts people per zone in a video, in real time, and raises an alert when a zone is crowded.

A producer runs YOLO on a video and sends one event per detected person to Apache Kafka. Spark Structured Streaming turns the events into metrics per zone and per 10-second window. The results go to PostgreSQL and a Streamlit dashboard.

![Dashboard showing three zones, their average number of people over time and one crowding alert](docs/dashboard.png)

*A real run on OpenCV's `vtest.avi`. The `junction` zone went over its limit in one window. [How to read the dashboard](#how-to-read-the-dashboard)*

## What it does

- **Detects people** with YOLO11n on the CPU.
- **Computes per zone and window:** average people, peak people and a crowding flag.
- **Uses event time:** results depend on when something happened in the video, not on when the message arrived.
- **Handles bad input:** duplicates are counted once, events that are too late are dropped, and malformed messages are stored with a reason.
- **Survives a crash:** Spark continues from its checkpoint, and writing a window twice does not create a second row.

**Privacy:** it only counts boxes. There is no face recognition, no identification and no tracking of a person from one frame to the next. Images are never sent or stored.

## How to read the dashboard

### 1. The zones

The camera image is divided into zones. You draw them in `config/zones.yaml`, and each one has its own limit.

<img src="docs/zones.png" width="560" alt="Three zones drawn on an empty image: back_walk, main_path and junction. Grey dots show where people were detected.">

Each grey dot is the position of one person's feet in one frame of the sample video (2,288 detections). Dots outside the zones are not counted. The picture has no camera image on purpose (see [Licence](#licence)).

### 2. One card per zone

<img src="docs/chart-details.png" width="370" alt="Card of the junction zone, with the details of one window shown under the mouse">

- **Big number:** average number of people in the latest finished 10-second window.
- **Status:** 🟢 Normal, or 🔴 Crowded when the average reaches the limit. The peak is the highest number of people in a single frame.
- **Chart:** the blue line is the average per window, and the dashed red line is the limit. Move the mouse over a point to see its details.

### 3. Alerts and rejected messages

![Dashboard with the junction zone marked as crowded, one crowding alert and three rejected messages](docs/dashboard-crowded.png)

Here `junction` has 4.3 people on average and a limit of 4, so it is crowded and appears under **Crowding alerts**. **Rejected messages** shows how many bad messages arrived, and why they were refused.

*This is the same video, stopped after 26 seconds. I added three broken messages by hand to show how they are handled.*

## Quick start

You need Docker with Compose, and about 4 GB of free memory (an estimate, not measured). The first build downloads PyTorch and Spark, so it takes a while.

```bash
docker compose up --build
```

Open http://localhost:8501. Allow about a minute after the video starts for the first results. The sample video plays in a loop.

To stop and delete all data: `docker compose down --volumes`.

### Without Docker or Kafka

You need Python 3.12, Java 17 and a PostgreSQL server. The producer writes files, and Spark reads them as a stream.

```bash
pip install -c constraints.txt -e ".[producer,stream,dashboard,dev]"
python scripts/download_assets.py
export STREAMSIGHT_DATABASE_URL=postgresql://USER:PASSWORD@localhost:5432/DATABASE

streamsight-producer --output-dir data/events --start-time 2026-01-01T00:00:00Z
streamsight-stream --input-dir data/events --once
python scripts/verify_e2e.py data/events     # counts again in plain Python and compares
streamlit run src/streamsight/dashboard.py
```

### Your own video

Set `STREAMSIGHT_VIDEO_PATH`, edit the polygons in `config/zones.yaml`, and check them with `python scripts/preview_zones.py`. All settings are in `src/streamsight/config.py`. Each one is an environment variable that starts with `STREAMSIGHT_`.

## Results

Measured on 28 December 2026 on a cloud machine with 2 virtual CPU cores (Intel Xeon, 2.10 GHz), 7 GB of memory and no GPU. `scripts/benchmark.py` repeats the measurements.

| What | Result | How |
|---|---|---|
| Detection speed | 38 ms per frame (median), 23 to 26 frames per second | 398 frames of 768×576, 3 runs after a warm-up |
| Stream throughput | about 6,700 to 8,600 events per second | 400,000 generated events read from files, 3 runs, no database write |
| Delay of a live result | 23 to 31 seconds after the window ends | Real-time run of 100 seconds, files in place of Kafka, YOLO and Spark sharing the 2 cores |
| mAP50-95 on coco128 | 0.505 for all classes, 0.540 for "person" | 128 images. **A sanity check only, see below** |
| Correct counts | 21 of 21 windows match | Real video, compared with a separate count in plain Python |

One camera at 5 frames per second with 6 people sends about 35 events per second.

**About the mAP:** the coco128 images come from the data YOLO was trained on. The score shows that the model is loaded and used correctly. It does not show how well it works on new images, and it is higher than a fair test would give.

## What is tested

| Part | Status |
|---|---|
| Event format, zones, windows, late events, duplicates, bad messages | Automated tests (`pytest`, with a real Spark stream) |
| Kafka producer | Tests with the mock broker of librdkafka, and the real broker in the CI smoke test |
| Real video to PostgreSQL | Run in full and also live, with files in place of Kafka |
| Crash recovery | The Spark job was killed in the middle of a batch and restarted. All windows were still correct |
| Docker Compose stack, real Kafka broker, Spark's Kafka connector | The CI smoke test starts the full stack. It checks that results arrive for all three zones, that people are counted, that a broken message is stored as rejected, that Spark continues after being killed, and that the dashboard is up |

The speed, delay and "21 of 21 windows" results above were measured with files in place of Kafka. The smoke test checks that the full stack works, not how fast it is or that every count is exact.

## Limitations

- **People are counted per frame, not followed.** The system knows that a zone holds 3 people on average. It does not know how many different people passed through.
- **Counts depend on the detector.** People who are far away or hidden behind something are missed. There is no measured accuracy for this video, because it has no labels here.
- **Results are not instant.** On the test machine they came 23 to 31 seconds after the end of each window. Spark waits 5 seconds for late events and then needs several micro-batches of 2 to 3 seconds.
- **The last window of a video stays open.** A window is written only when newer events show that it is finished.
- **It runs on one machine:** one Kafka broker, and Spark in local mode. There is no encryption or login on Kafka. Do not put it on the internet as it is.

## Project layout

```
config/zones.yaml            zones and their crowding limits
src/streamsight/
  events.py                  event format
  producer.py, detector.py   video, YOLO and event time
  sinks.py                   Kafka or files
  transforms.py              all streaming logic, as pure functions
  stream_job.py              connects Spark to its source and to PostgreSQL
  store.py, dashboard.py     database and dashboard
scripts/                     downloads, benchmarks, checks
tests/
```

[ARCHITECTURE.md](ARCHITECTURE.md) explains the design and the choices behind it.

## Tests

```bash
export STREAMSIGHT_TEST_DATABASE_URL=postgresql://USER:PASSWORD@localhost:5432/TEST_DATABASE
pytest
```

Without this variable the PostgreSQL tests are skipped. Use an empty database: the tests delete the tables.

## Licence

The code is under the [GNU AGPL-3.0-or-later](LICENSE). Ultralytics YOLO is under AGPL-3.0, and this project imports it, so the project uses the same licence. If you run a changed version as a network service, you must offer its source code to the users.

| Used | Licence |
|---|---|
| Ultralytics and the YOLO11n weights | AGPL-3.0 |
| Kafka, Spark, confluent-kafka, OpenCV, Streamlit | Apache-2.0 |
| PyTorch | BSD-3-Clause and others |
| PostgreSQL | PostgreSQL License |
| psycopg | LGPL-3.0 |
| PyYAML | MIT |
| pandas, Altair | BSD-3-Clause |

The weights, the video and the images are not in this repository. `scripts/download_assets.py` gets them from their original addresses. The video comes from the OpenCV repository (Apache-2.0), but I found no separate licence for the footage, so no frame of it is shown here. The coco128 archive contains a GPL-3.0 licence file, and the photos in COCO belong to their Flickr authors.

## Credits

Built by Mohamed Fouad Rabahi with the assistance of Claude (Anthropic), which wrote most of the first version of the code and documentation.
