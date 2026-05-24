The project: a Last.fm “top music trends” pipeline
Last.fm is the right pick for a beginner: free API key with no OAuth dance, no credit card, clean JSON responses, and just enough real-world messiness (nulls, inconsistent fields, duplicates across artists) to make the cleaning step meaningful. You’ll pull top artists and their top tracks, then aggregate into insights like “top genres by playcount” or “most prolific artists in a tag.”
Architecture (medallion, all local)
    •    Bronze — raw JSON dumped to data/bronze/, exactly as the API returned, partitioned by extraction date. No cleaning, no schema enforcement.
    •    Silver — Parquet files in data/silver/, flattened, typed, deduped, consistent column names. One row per logical entity.
    •    Gold — Parquet files in data/gold/, aggregated and business-ready (e.g., top_genres_by_playcount, artist_track_diversity).
Stack (everything is pip install, zero Docker for v1)
    •    Ingestion: Python + requests
    •    Storage: local Parquet via pyarrow
    •    Compute: DuckDB — a single-file SQL engine that reads Parquet directly with no server
    •    Orchestration: Prefect — Python decorators (@flow, @task), no scheduler daemon needed for local runs
I’m specifically steering you away from Docker, Airflow, and any cloud account for this first pass. They each cost ~30 minutes of setup friction that you don’t have, and none of them teach you the medallion concept any better than the lighter tools above. You can layer them in for v2.
Suggested 2-hour timeline
15 min — Last.fm API key, Python venv, install packages
30 min — Bronze extractor with retry + date-partitioned output
30 min — Silver: DuckDB SQL to flatten and type-cast into Parquet
30 min — Gold: aggregation queries (top-N, joins, ratios)
15 min — Wrap in a Prefect flow, run end-to-end, verify row counts
Key takeaways for a beginner
    1.    Bronze is sacred — never transform on ingest. If your silver logic has a bug, you replay from bronze rather than re-hitting the API. This is the single most important habit the medallion pattern teaches.
    2.    Idempotency matters. Running the pipeline twice should produce the same result. Use partition keys like extracted_at=2026-04-26/ rather than overwriting files.
    3.    Schema-on-read vs schema-on-write. Bronze accepts whatever the source gives you; silver enforces a contract. Knowing where to draw that line is most of the job.
    4.    DuckDB + Parquet is the modern data stack in miniature. The SQL you write here is the same SQL you’d write in Snowflake or BigQuery — the skill transfers directly.
    5.    Orchestration is not just scheduling. Prefect’s real value is retries, observability, and dependency tracking. That’s why a @flow beats a bash script even when both “work.”
Want me to scaffold the folder structure and starter files for each layer next?