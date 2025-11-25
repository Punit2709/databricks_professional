Got it — I rewrote the **VACUUM** notes into a longer, clearer, fully actionable Markdown file suitable for posting or sharing. I fixed the missing points, added practical cautions, examples, and a short safe-run checklist. I’ve also included authoritative references so readers can dig deeper.

Below is the full Markdown. I placed the most important claims and examples with citations to Databricks / Azure docs and error docs.

---

# **VACUUM in Databricks — Detailed Notes**

`VACUUM` removes unused or unreferenced files from a table directory. Its behavior depends on the table format (Delta, Iceberg, or other). Use VACUUM to reclaim storage and keep table directories tidy — but use it carefully because it permanently deletes files and affects time travel.

> **Key takeaway:** The default retention window for VACUUM is **7 days**. Files older than this and no longer referenced by the table may be deleted. If you need to retain history longer (for time travel), increase the retention property before vacuuming. ([Databricks Documentation][1])

---

## Table of contents

1. VACUUM behavior by table type
2. Syntax & modes
3. Important configuration and properties
4. Safety, risks, and best practices
5. Step-by-step safe VACUUM workflow (recommended)
6. Examples (SQL)
7. Quick troubleshooting / common errors
8. References

---

## 1) VACUUM behavior by table type

### Delta tables

* VACUUM removes: (a) files not managed by Delta; (b) data files no longer referenced by the Delta transaction log that are older than the retention period. Delta skips directories beginning with `_` (for example `_delta_log`), except valid partitions that themselves start with `_`. ([Databricks Documentation][1])
* Running VACUUM reduces how far back you can use **time travel** — any versions older than the retention window are no longer accessible. ([Microsoft Learn][2])
* Databricks **Predictive Optimization** can automatically run VACUUM as part of table maintenance for Unity Catalog managed tables (so manual VACUUM might not be necessary if predictive optimization is enabled). ([Databricks Documentation][3])

### Iceberg tables

* Only `VACUUM` **without** a RETAIN clause is supported on Iceberg in Databricks; retention is effectively fixed (7 days). Predictive optimization can also run VACUUM for Iceberg-managed tables where supported. ([Databricks Documentation][1])

### Non-Delta / other tables

* VACUUM removes uncommitted/old files older than the retention threshold (default 7 days). Databricks may automatically perform VACUUM during writes for these table types. ([Microsoft Learn][4])

---

## 2) Syntax & modes

```sql
VACUUM table_name { { FULL | LITE } | RETAIN num HOURS | DRY RUN } [...]
```

* **RETAIN num HOURS** — keep files that were removed from the transaction log within the last `num` hours. If omitted, default retention applies (see table property below). ([Databricks Documentation][1])
* **DRY RUN** — lists up to 1000 files that *would* be deleted, without deleting them. Use DRY RUN first when unsure. ([Databricks Documentation][1])
* **FULL** (default on DBR 16.1+) — scans the table directory and deletes unreferenced files and non-table files.
* **LITE** — uses the Delta log to identify deletable files (faster on large tables) but may fail if the log has been pruned; if LITE cannot complete, `DELTA_CANNOT_VACUUM_LITE` is raised and you must run `VACUUM FULL`. ([Databricks Documentation][5])

---

## 3) Important configuration and properties

* **Retention window property**: `delta.deletedFileRetentionDuration` (default `7 days`). This controls how long deleted files are retained for time travel and how VACUUM determines deletable files. Change before vacuuming if you require longer time travel. Example:

  ```sql
  ALTER TABLE table_name
  SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = '30 days');
  ```

  After changing this, VACUUM will use the longer retention. ([Microsoft Learn][2])

* **Safety check**: Delta enforces a retentionDuration check by default to prevent accidental short retention runs. If you are absolutely certain that no long-running read/write is active, you can disable this safety check (not recommended) by setting:

  ```sql
  SET spark.databricks.delta.retentionDurationCheck.enabled = false;
  ```

  Only turn this off if you understand the risks. ([Databricks Documentation][1])

* **Log retention vs file retention**:

  * `delta.logRetentionDuration` controls how long Delta keeps transaction log entries (versions); default is typically larger than file retention (e.g., 30 days). Make sure log retention and file retention align with your time-travel and compliance needs. ([Xebia][6])

---

## 4) Safety, risks, and best practices

### Main risks

* **Permanent deletion** — VACUUM permanently deletes files older than retention and unreferenced; you cannot recover deleted versions for time travel beyond that window. ([Databricks Documentation][1])
* **Concurrent readers/writers** — If VACUUM deletes files still used by long-running readers or streaming jobs, queries can fail or tables may become corrupted. Always choose a retention longer than the longest-running transaction/stream lag. ([kb.databricks.com][7])

### Recommendations

1. **Never set retention below 7 days** unless you have a strict, validated reason and full awareness of concurrent jobs. 7 days is recommended as a minimum safety margin. ([Databricks Documentation][1])
2. **Use DRY RUN** first. Inspect the listed files.
3. **Prefer VACUUM LITE** for large, well-maintained Delta tables (faster), but be ready to fallback to FULL if LITE fails. ([Databricks Documentation][5])
4. **Coordinate with streaming consumers** — ensure no active readers depend on files older than your retention.
5. **Schedule vacuum during low-activity windows** if manual.
6. **Consider Predictive Optimization** (Unity Catalog managed tables) which automates VACUUM/OPTIMIZE/ANALYZE when available and appropriate. ([Databricks Documentation][3])

---

## 5) Safe VACUUM workflow (recommended)

1. **Check table properties / retention**

   ```sql
   SHOW TBLPROPERTIES table_name;
   -- or
   DESCRIBE EXTENDED table_name;
   ```
2. **Set retention if needed (set before vacuuming)**

   ```sql
   ALTER TABLE table_name
   SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = '30 days');
   ```
3. **Run DRY RUN first**

   ```sql
   VACUUM table_name DRY RUN;
   ```

   Inspect the output and ensure files are what you expect (note: up to 1000 files shown). ([Databricks Documentation][1])
4. **If satisfied, run VACUUM** (choose RETAIN or FULL/LITE as necessary)

   ```sql
   VACUUM table_name RETAIN 168 HOURS;  -- 7 days
   -- or
   VACUUM table_name FULL;
   ```
5. **Monitor consumer jobs** (streams, long reads) after vacuum; be ready to restore from backup if necessary.

---

## 6) Examples

**Dry run example**

```sql
VACUUM my_schema.my_table DRY RUN;
```

**Vacuum with custom retention (72 hours)**

```sql
VACUUM my_schema.my_table RETAIN 72 HOURS;
```

**Vacuum FULL**

```sql
VACUUM my_schema.my_table FULL;
```

**Make table keep deleted files 30 days**

```sql
ALTER TABLE my_schema.my_table
SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = '30 days');
```

**Disable retention safety check (dangerous — only if you fully understand consequences)**

```sql
SET spark.databricks.delta.retentionDurationCheck.enabled = false;
VACUUM my_schema.my_table RETAIN 1 HOURS;
-- Re-enable or reset when done
SET spark.databricks.delta.retentionDurationCheck.enabled = true;
```

> Use the last block only in isolated, controlled situations.

---

## 7) Troubleshooting / common errors

* **`DELTA_CANNOT_VACUUM_LITE`** — LITE mode cannot complete (some files are not referenced by the Delta log). Solution: run `VACUUM FULL`. ([Databricks Documentation][5])
* **Files listed in DRY RUN but not expected** — check whether those files are used by older table versions, streaming consumers, or external processes. Don’t delete if unsure.
* **Unexpected query failures after VACUUM** — likely you vacuumed files still in use; ensure conservative retention and coordinate with consumers.

---

## 8) References (official docs)

* Databricks VACUUM (Delta) docs. ([Databricks Documentation][1])
* Azure Databricks: Remove unused data files with VACUUM. ([Microsoft Learn][2])
* Predictive Optimization (automatic VACUUM/OPTIMIZE) and requirements. ([Databricks Documentation][3])
* Error docs: `DELTA_CANNOT_VACUUM_LITE`. ([Databricks Documentation][5])

---

[1]: https://docs.databricks.com/aws/en/sql/language-manual/delta-vacuum?utm_source=chatgpt.com "VACUUM | Databricks on AWS"
[2]: https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/delta-vacuum?utm_source=chatgpt.com "VACUUM - Azure Databricks"
[3]: https://docs.databricks.com/aws/en/optimizations/predictive-optimization?utm_source=chatgpt.com "Predictive optimization for Unity Catalog managed tables"
[4]: https://learn.microsoft.com/en-us/azure/databricks/delta/vacuum?utm_source=chatgpt.com "Remove unused data files with vacuum - Azure Databricks"
[5]: https://docs.databricks.com/aws/en/error-messages/error-classes?utm_source=chatgpt.com "Error conditions in Databricks"
[6]: https://xebia.com/blog/databricks-lakehouse-optimization-a-deep-dive-into-vacuum/?utm_source=chatgpt.com "A Deep Dive Into Delta Lake's VACUUM"
[7]: https://kb.databricks.com/delta/vacuum-best-practices-on-delta-lake?utm_source=chatgpt.com "VACUUM best practices on Delta Lake"
