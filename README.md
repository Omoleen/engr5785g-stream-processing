# PySpark Structured Streaming: Sustained Elevated Heart Rate Monitor

Detects patients with elevated heart rate (avg HR > 100 bpm) in two consecutive
2-minute tumbling windows, using a two-stage PySpark Structured Streaming pipeline.

---

## Requirements

- Python 3.11
- Java 17 (exact; Spark 3.5.1 rejects newer JDKs)

```bash
brew install openjdk@17
```

---

## Setup

```bash
python3.11 -m venv .venv
source .venv/bin/activate
make setup    # installs Python deps into .venv
make check    # verifies Java 17 is resolvable
```

---

## Dataset

**Source:** Kaggle, [`prokashbarmancu/iomt-alert`](https://www.kaggle.com/datasets/prokashbarmancu/iomt-alert)  
**File:** `patients_data_with_alerts.xlsx`, 50,000 rows, one reading per patient (static snapshot, no timestamps).

Place the file at:

```text
data/patients_data_with_alerts.xlsx
```

**How the producer reshapes the snapshot into a stream:**

The dataset has no timestamps and far more than 50 patients, so the producer
maps every row into a 50-patient pool (`patient_id = row_index % 50 + 1`) and
assigns synthetic `event_time` values so that exactly 4 readings per patient fall
inside each 2-minute window. Rows are grouped by their minute-precision timestamp
and written as newline-delimited JSON batches (one file per group, 0.2 s apart)
into `data/stream_in/`, simulating a live sensor feed.

---

## How to Run

Start the Spark job **first** in terminal 1, then feed it from terminal 2.

**Terminal 1: start the streaming job**

```bash
make stream
```

**Terminal 2: replay the dataset**

```bash
make produce
```

Alerts appear in terminal 1 as Spark console micro-batches with columns
`patient_id`, `window_start`, `window_end`, `avg_hr`.

**Two-stage design:** the pipeline runs two streaming queries.  
Stage 1 reads JSON from `data/stream_in/`, computes windowed averages, filters
for avg HR > 100, and writes elevated windows to `data/elevated/`.  
Stage 2 reads from `data/elevated/` and applies per-patient stateful logic
(`applyInPandasWithState`) to detect consecutive elevated windows, emitting
alerts to the console. The two-stage split is required because Spark 3.5.1
rejects `applyInPandasWithState` in append mode chained directly after a
windowed aggregation.

---

## Tests

```bash
make test
```

---

## Design Notes

### Why tumbling windows?

A 2-minute tumbling (non-overlapping) window produces exactly one average per
patient per interval. "Sustained elevation" is defined as two consecutive
elevated buckets, which maps directly to two adjacent tumbling windows. Sliding
windows would double-count readings that fall in overlapping intervals, inflating
the average and producing spurious alerts. Session windows would fragment a
steady vitals feed into many short sessions, making the consecutive-window check
unreliable.

### Where state lives

There are two state stores:

1. **Windowed aggregation (Stage 1).** Spark maintains a running sum and count
   per `(patient_id, window)` key in memory/disk until the watermark
   (`event_time` + 4 minutes) passes the window's end, at which point the
   window closes and the aggregate is emitted. The 4-minute watermark allows up
   to 4 minutes of late data before a window is finalized.

2. **`applyInPandasWithState` (Stage 2).** Each patient has a state entry keyed
   by `patient_id` that stores the `window_end` timestamp of the most recent
   elevated window seen in previous micro-batches. When a new elevated window
   arrives for a patient, the operator checks whether its `window_start` equals
   the stored `window_end` (i.e. the two windows are directly adjacent). If so,
   an alert is emitted. If the patient's HR drops below the threshold at any
   point, the stored end timestamp is cleared, so a single isolated spike never
   triggers an alert.

### Alert condition

An alert fires when a patient's average HR exceeds 100 bpm in **two consecutive
2-minute windows** with no gap between them. Isolated spikes are suppressed
because they have no adjacent elevated neighbor.

---

## Alert Output

Sustained-HR alerts printing in the Spark console. Each flagged window's
`window_start` matches the previous elevated window's `window_end`, confirming
the two-consecutive-window condition.

![Alert output in the Spark console](docs/alert_screenshot.png)
