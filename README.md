# FinStream 360
**Rajashekhar Kappa · Banking data engineering portfolio**

[Explore the interactive settlement dashboard](https://rajashekhar9390.github.io/rajashekhar-kappa/finstream.html) · [Azure setup](AZURE.md) · [Test results](benchmark.json)

A payment switch says a transaction posted, but the settlement statement has no matching row. Is money missing, or is the reversal still on its way? This project reproduces that operational question with synthetic INR data. Choose **Before reversals** on the dashboard, then switch back to see which exceptions remain.

![Settlement dashboard with simulated payments](preview.jpg)

## What ran

| Environment | Test | Verified result |
|---|---|---|
| Azure Data Factory and ADLS Gen2 | ForEach and Copy moved two JSONL feeds within the lake | Both files matched the originals byte for byte. Recomputing the results in Cloud Shell reproduced every aggregate. |
| Apache Spark 4.0.1 and Delta Lake 4.0.0, local | Applied 132 reversals to 10,000 synthetic payments, then replayed them | Exceptions fell from 161 to 29. Delta history showed 132 updates on the first merge and zero on replay. |
| Python and SQLite, local | Reconciled one million synthetic payments | The dashboard shows this larger run. |

[Azure test details](AZURE.md) · [PySpark notebook](FinStream360_Free.py) · [Console output](execution.txt) · [Delta checks](verified.json)

The Spark notebook regenerates the small fixture independently. It was imported into Databricks Free Edition. Execution there remains unverified. The Azure copy test and the local Spark test ran separately.

### Replay the Spark test

Use Python 3.12 and Java 21 in a fresh environment. The first run downloads dependencies from PyPI and Maven. The runner supplies the Spark session and console display function. It creates a separate local schema on each run and replaces verified.json.

~~~sh
python -m pip install pyspark==4.0.1 delta-spark==4.0.0
python execute.py
~~~

## January close

| Local run | Result |
|---|---:|
| Customers / unique payments | 50,000 / 1,000,000 |
| Raw events including retries and changes | 1,027,256 |
| Duplicate deliveries / rejected rows | 10,000 / 4,000 |
| Posted / failed / reversed | 927,921 / 58,823 / 13,256 |
| Unmatched before / after late events | 16,031 / 2,775 |
| Missing / different amount / statement only | 930 / 1,844 / 1 |

The 13,256 reversals remove the obligation to settle those payments. The remaining 2,775 rows need review. This is a deterministic demonstration. Both feeds come from the same generator and discrepancies are injected. No customer or employer records are included.

## Reproduce locally

Python 3.11+ with SQLite, no pip dependencies for the local run. Run from the repository root. On Windows, py can replace python.

~~~sh
python -m unittest -v
python generate.py
python pipeline.py
python render.py
~~~

For a paced streaming simulation, run **python replay.py**. It appends ten late events per second to a fresh demo directory and prints the remaining exception count. Use --out demo2 for another run.

Open **run/finstream.html** in a browser. Review **run/exceptions.csv** for transaction IDs and **run/branches.csv** for historical branch totals. The default demo uses 10,000 payments. To regenerate the published scale, use a fresh directory.

~~~sh
python generate.py --rows 1000000 --customers 50000 --out million
python pipeline.py million
python render.py million
~~~

Repeat the pipeline command to check replay safety. Keep the same input files and database together. Use a new directory for a new statement or changed generator settings.

## Data flow

~~~mermaid
flowchart TD
 A[Switch payment events] --> B[Bronze audit log]
 C[Late reversals] --> B
 B --> D{Valid record?}
 D -->|No| E[Quarantine]
 D -->|Yes| F[Latest version per payment]
 F --> G[Posted payments]
 H[Settlement CSV] --> I[Full reconciliation]
 G --> I
 I --> J[Exception queue]
 I --> K[Dashboard snapshot]
 L[Customer change history] --> M[Branch totals as of payment date]
 G --> M
~~~

The portfolio dashboard is a static snapshot with interactive filters. The Event Hubs and Azure Databricks streaming path is supplied for development and has not been tested in Azure.

## Design choices

- Payment grain is one row per txn. Amounts stay in integer paise. A higher version replaces current state. Equal versions must have identical content. A conflicting equal version is outside this demo contract.
- Each local microbatch commits raw events, quarantine, latest state and byte offset together. Inputs must be append-only UTF-8 JSON lines with stable names. A partial last line waits for the next run. One writer per database.
- Customer changes use SCD Type 2. The next effective date closes the previous period. A payment on the change date belongs to the new branch. See model.sql for the range join.
- A statement-only record has no payment date or channel. It appears in the overall totals only. Match rate divides exact matches by the union of posted and statement keys. Absolute gap sums absolute differences, so opposite errors cannot cancel.
- The dashboard uses the first completed payment snapshot as the baseline. The second snapshot includes the late feed. Generated totals represent the January business calendar, not wall-clock throughput.

## Interview walkthrough

**Why did the first report overstate missing settlements?** The statement already excluded reversed payments, while the first switch extract still showed them as posted.

**Why keep the raw log?** It distinguishes transport retries from unique transfers and lets an analyst inspect a rejected payload.

**What happens if the job crashes?** The local transaction rolls back the uncommitted batch and its offset. The recovery test injects an error before the offset write. Azure uses separate Delta commits and checkpoints, so readers should wait for a successful job before publishing a close.

**Next production checks** would include independent control totals, equal-version conflict handling, source CDC deletes, authenticated monitoring and sign-off for a closed business date.
