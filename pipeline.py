from pathlib import Path

from prefect import flow, task

from data_project import (
    DEFAULT_BRONZE_ROOT,
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
    LastFMConfig,
    build_gold,
    build_silver,
    extract_bronze,
)


@task(retries=3, retry_delay_seconds=5)
def bronze_task(config: LastFMConfig, bronze_root: Path):
    return extract_bronze(config=config, output_root=bronze_root)


@task
def silver_task(bronze_root: Path, silver_root: Path, extraction_date: str):
    return build_silver(
        bronze_root=bronze_root,
        silver_root=silver_root,
        extraction_date=extraction_date,
    )


@task
def gold_task(silver_root: Path, gold_root: Path):
    return build_gold(silver_root=silver_root, gold_root=gold_root)


@flow(name="lastfm-trends-pipeline", log_prints=True)
def lastfm_pipeline(
    bronze_root: Path = DEFAULT_BRONZE_ROOT,
    silver_root: Path = DEFAULT_SILVER_ROOT,
    gold_root: Path = DEFAULT_GOLD_ROOT,
) -> None:
    config = LastFMConfig.from_env()

    bronze_result = bronze_task(config, bronze_root)
    silver_result = silver_task(bronze_root, silver_root, bronze_result.extraction_date)
    gold_result = gold_task(silver_root, gold_root)

    print(f"Bronze: {len(bronze_result.files_written)} files under {bronze_result.output_root}")
    print(f"Silver: {len(silver_result.files_written)} files under {silver_result.output_root}")
    print(f"Gold:   {len(gold_result.files_written)} files under {gold_result.output_root}")


if __name__ == "__main__":
    lastfm_pipeline()
