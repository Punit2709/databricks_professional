# Databricks Structured Streaming Joins and Related Concepts


# 1. Static–Stream Joins (Stream–Static Joins)

A **static‑stream join** merges one continuously updating stream with a static dataset (batch). It is also referred to as a **stream‑static join**.

This type of join is **stateless**, meaning Spark does not maintain state for the static side. The static dataset remains fixed within each micro‑batch and is re-read every time the streaming job processes data.

## 1.1 What Static–Stream Join Means

* One side is **streaming** → infinite, unbounded, continuously arriving data.
* The other side is **static** → finite dataset loaded once per micro‑batch.
* Spark performs a standard batch join for each micro‑batch of the stream.
* No state accumulation is required because the static side does not change during the micro-batch.

---

## 1.2 Typical Use Cases

Static‑stream joins are commonly used for real-time data enrichment:

* Enriching streaming transactions with customer master data.
* Enriching event logs with device metadata.
* Adding lookup attributes (region, category, type, owner, etc.) to streaming events.

Example: Joining a stream of **orders** with a static **customers** table to add customer profile fields.

---

## 1.3 Behavior of Static–Stream Joins

* For each micro‑batch, Spark loads the static table (usually Delta).
* It performs a join between the micro-batch streaming rows and the static table.
* There is **no state to maintain**, so no watermark is required.
* Result rows are produced immediately each batch.

Spark essentially treats this as:

```
for each microbatch in stream:
    run batch join (streamBatch JOIN staticTable)
```

---

## 1.4 Constraints & Best Practices

1. **Static dataset size** should be manageable (small or medium).
2. Spark may choose to **broadcast** the static dataset if small.
3. Use **Delta tables** for static lookups → benefits:

   * ACID consistency
   * Latest version automatically read per micro-batch
4. No watermark required (static DF is not stateful).
5. Some join types (e.g., right outer join when static is on the right) may not be supported.

---

## 1.5 Example (PySpark)

```python
streamingDF = spark.readStream.table("orders")
staticDF = spark.read.table("customers")

joined = streamingDF.join(
    staticDF,
    streamingDF.customer_id == staticDF.id,
    "inner"
)

query = (
    joined.writeStream
        .option("checkpointLocation", checkpoint_path)
        .toTable("orders_with_customer_info")
)
```

---

# 2. Stream–Stream Joins

A **stream‑stream join** merges two continuously updating (unbounded) streams. This is a **stateful** operation.

Spark must maintain state from both streams until it can determine whether rows match.

---

## 2.1 Why Are Stream–Stream Joins Stateful?

Because future events may match past events, Spark must keep older rows from both streams in state storage. State is removed only when watermarks and event-time rules ensure no future match is possible.

---

## 2.2 Supported Join Types

Stream–stream joins support:

* Inner join
* Left outer join
* Right outer join
* Full outer join
* Left semi join

> **Note:** Outer joins require strict watermarking rules and time constraints.

---

## 2.3 Watermarking Requirements

Watermarks are mandatory for most stream–stream joins.

### Inner joins

* Watermarks **optional but recommended**.

### Outer joins (left/right/full)

* Watermarks **required**.
* Spark uses watermarks to determine when unmatched records may be dropped.

---

## 2.4 Event-Time Constraints (Critical Requirement)

Stream–stream joins must use **time-based** join conditions to limit state growth.

Two patterns are supported:

### 1. Time-range join condition

Example:

```sql
order_time BETWEEN ship_time AND ship_time + INTERVAL 1 HOUR
```

### 2. Window-based join

Example:

```python
leftDF.withWatermark(...).groupBy(window(...))
rightDF.withWatermark(...).groupBy(window(...))
left.window == right.window
```

These constraints allow Spark to clean up old state safely.

---

## 2.5 State Cleanup Logic

State is removed after:

```
watermark > event_time + time_constraint
```

This prevents unbounded memory growth.

---

## 2.6 Output Mode Restrictions

Stream–stream joins **require Append mode**.

Update or Complete mode is not allowed.

---

## 2.7 Example (PySpark)

```python
orders = spark.readStream.table("orders")
shipments = spark.readStream.table("shipments")

ordersWm = orders.withWatermark("order_time", "2 hours")
shipsWm = shipments.withWatermark("ship_time", "3 hours")

from pyspark.sql.functions import expr

joined = ordersWm.join(
    shipsWm,
    expr("""
        order_id = shipment_id AND
        ship_time >= order_time AND
        ship_time <= order_time + interval 1 hour
    """),
    "inner"
)

query = joined.writeStream.outputMode("append").format("console").start()
```

---

# 3. Watermarking

A **watermark** defines the allowed lateness of event-time data.

It helps Spark drop old state safely.

---

## 3.1 How Watermarks Work

Spark tracks:

```
currentEventTime = max event_time seen
watermark = currentEventTime - delayThreshold
```

Any data older than the watermark is considered **late**.

---

## 3.2 Why Use Watermarks?

Without watermarks:

* State grows unbounded.
* Windows never close.
* Outer joins cannot finalize.

Watermarks guarantee:

* Bounded memory usage.
* Correct window finalization.
* Late data within allowed delay is still processed.

---

## 3.3 Syntax

```python
df = df.withWatermark("eventTime", "10 minutes")
```

Watermark must be applied **before** aggregation or join.

---

## 3.4 Watermarks in Update Mode

* Intermediate updates emitted for each trigger.
* Windows stay open until watermark passes.

---

## 3.5 Watermarks in Append Mode

* Only final results emitted (after watermark passes window end).

---

Here is the **rewritten Windowing section only**, from scratch, clean, structured, and fully detailed — **without touching your canvas**.

---

# **4. Windowing in Structured Streaming**

Windowing allows Spark to group an unbounded stream of events into **time-based buckets**, enabling aggregations, analytics, and time-aware joins.

Spark supports **three types of event-time windows**.

---

## **4.1 Tumbling Windows (Fixed Windows)**

**Characteristics**

* Non-overlapping time buckets
* Fixed size (e.g., 10 minutes, 1 hour)
* Each event belongs to exactly one window

**Use When**

* You need periodic, fixed-time reporting
* You want simple, non-overlapping metrics
* Example use cases:

  * Hourly sales aggregation
  * 10-min traffic summary
  * Daily log aggregation

**Example**

```python
df.groupBy(
    window(col("timestamp"), "10 minutes")
).count()
```

---

## **4.2 Sliding Windows (Hopping Windows)**

**Characteristics**

* Windows overlap
* Events may appear in multiple windows
* Defined by:

  * window length
  * slide interval

**Use When**

* You need **rolling** or **moving** analysis
* You want smooth curves for dashboards
* Example use cases:

  * Rolling 5-minute metrics sliding every 1 minute
  * Trend detection
  * Moving averages

**Example**

```python
df.groupBy(
    window(col("timestamp"), "10 minutes", "5 minutes")
).count()
```

---

## **4.3 Session Windows**

**Characteristics**

* Dynamic window size
* Grouped by periods of activity
* Window ends when there is no event for a specified **gap duration**

**Use When**

* You need user-behavior grouping
* You want to detect activity sessions
* Example use cases:

  * Website clickstream sessions
  * User app usage sessions
  * Fraud behavior patterns
  * IoT device "active intervals"

**Example**

```python
from pyspark.sql.functions import session_window

df.groupBy(
    session_window("timestamp", "10 minutes")
).count()
```

---

## **4.4 Windows in Joins**

Windows can also be used to constrain stream-stream joins.

**Why?**

* Joins without time constraints cause **unbounded state growth**
* Window columns help limit join scope
* Ensures Spark knows when old data cannot match new data

**Example**

```python
left = leftStream.withWatermark("ts", "10 minutes")
right = rightStream.withWatermark("ts", "10 minutes")

leftWithWindow = left.withColumn("w", window("ts", "10 minutes"))
rightWithWindow = right.withColumn("w", window("ts", "10 minutes"))

joined = leftWithWindow.join(rightWithWindow, "w")
```

---

## **4.5 Why Do We Use Windows at All?**

Windows help to:

✔ Convert unbounded streaming data into **manageable, meaningful time groups**
✔ Limit state size for aggregations and joins
✔ Handle late data with watermarks
✔ Power dashboards, reports, trend analysis, and monitoring
✔ Detect user behavior and temporal correlations

---

## **4.6 Which Window Should You Use? (Summary)**

| Window Type  | When to Use                       | Examples                              |
| ------------ | --------------------------------- | ------------------------------------- |
| **Tumbling** | Fixed intervals, clean buckets    | Hourly sales, periodic reports        |
| **Sliding**  | Rolling metrics, overlapping time | Moving averages, trending dashboards  |
| **Session**  | Activity-based grouping           | Clickstream sessions, fraud detection |

---

# 5. Triggers

Triggers define how often Spark processes data.

---

## 5.1 Fixed Interval (processingTime)

```python
.trigger(processingTime="10 seconds")
```

Default (if not provided): **500 ms**.

---

## 5.2 AvailableNow

* Replaces `Trigger.Once`
* Processes all data and stops

---

## 5.3 Continuous Processing

* Experimental
* Not supported by all sources/sinks

---

# 6. Output Modes

Spark supports three output modes:

### 1. Append

* Only new rows written
* Required for stream–stream joins

### 2. Update

* Only rows that changed
* Not supported for stream-stream joins

### 3. Complete

* Entire result table output each trigger
* Only for aggregations

---

# 7. Late Data

Spark may drop data older than the watermark.

### Guarantees:

* Data **within** watermark delay will not be dropped.
* Data **older than** watermark *may* be dropped.

Choose watermark carefully.

---

# 8. Join State Management

Stream–stream joins maintain **state**.

### Default State Store: HDFS-based

### Better State Store: RocksDB

Enable using:

```python
spark.conf.set(
  "spark.sql.streaming.stateStore.providerClass",
  "com.databricks.sql.streaming.state.RocksDBStateStoreProvider"
)
```

---

## 8.1 Changelog Checkpointing (Recommended)

Reduces checkpoint file sizes.

---

## 8.2 Metrics

State store metrics available via `StreamingQueryProgress`.

---

## 8.3 Tuning Suggestions

* Increase `spark.sql.shuffle.partitions`.
* Enable compression.
* Use event-time constraints + watermarks.

---
