# Azure development runbook

These assets are supplied for a development workspace. Only local results are benchmarked. Compute, storage and event ingestion may incur charges.

~~~mermaid
flowchart TD
 A[Blob Storage] --> B[ADF binary copy]
 B --> C[ADLS incoming]
 C --> D[Auto Loader]
 E[Python producer] --> F[Event Hubs]
 F --> G[Kafka source]
 D --> H[Structured Streaming]
 G --> H
 H --> I[Bronze and rejects]
 H --> J[Delta MERGE]
 J --> K[Reconciliation view]
 L[Statement CSV] --> K
 J --> M[Branch volume]
 N[Customer history] --> M
~~~

1. Generate a small local run. Use an isolated Unity Catalog dev schema main.finstream and an external volume named landing on ADLS Gen2. Grant the job identity use of catalog and schema, read/write volume, create table/view and access to its tables. Choose dedicated compute with Delta, Kafka and Unity Catalog support. Configure auto-termination.
2. Put customers.csv and statement.csv at the volume root. Place payments.jsonl in incoming/ with a unique, immutable file name. Keep checkpoints outside incoming. Never publish credentials or generated account records.
3. Authenticate the Databricks CLI to the dev workspace. Set BUNDLE_VAR_cluster to the existing compute ID. From the repo root run the following.

~~~sh
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev settlement
~~~

4. Capture the first result below. Add late.jsonl to incoming/ and rerun. Compare against a local run with identical sizes. Repeating the job should not increase the count of unique payments.

~~~sql
SELECT result, count(*) AS items,
       sum(abs(coalesce(paise,0)-coalesce(settled,0))) AS gap_paise
FROM main.finstream.recon GROUP BY result;
SELECT status, count(*) FROM main.finstream.payments GROUP BY status;
SELECT sum(volume) FROM main.finstream.branch_volume;
~~~

5. Optional ADF route. Import adf.json into an existing factory after defining binary datasets DS_Switch (Blob) and DS_Incoming (ADLS incoming), each with a string file parameter bound to its filename. Use managed identity for storage. Configure LS_Databricks and import stream.py as /Shared/finstream/stream. Pass one filename per invocation for separate snapshots. Avoid concurrent scheduling with the bundle.
6. Optional live route. Use a clean schema and volume with reference files. Create a development Event Hub called payments. Store the namespace Listen connection string in a Key Vault-backed secret scope called finstream under listen. Run stream.py with source=events, mode=live and namespace set to the bare namespace name. Set EVENTHUB_SEND privately to a separate send connection string. Install azure-eventhub in the producer environment. Run python publish_events.py run/payments.jsonl then python publish_events.py run/late.jsonl. Stop the stream after processing. Do not reset checkpoints while reusing Delta transaction IDs.
7. Clean up only dedicated demo resources. Stop compute, remove the demo job with the bundle CLI and review remaining storage and Event Hubs costs.

The two ingestion paths are alternatives. Local byte offsets and cloud stream checkpoints use different recovery mechanisms. Validation in Spark uses permissive JSON parsing, so compare malformed payload behavior before deployment. Reference files are static for one close. Azure SQL serving, Synapse, Azure Functions alerts, native database CDC, Power BI and production monitoring are outside this release.
