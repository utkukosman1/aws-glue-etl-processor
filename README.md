# AWS Glue ETL Processor with PySpark

A data transformation pipeline built on AWS Glue and Apache Spark. Handles multi-source ingestion (JSON/CSV), rule-based cleaning, customer batching, and Spark part-file merging into single output files.

## Overview

This pipeline was part of a production data engineering workflow. It is published here as a portfolio piece to demonstrate:

- AWS Glue job development with PySpark
- YAML-driven rule configuration (`rulebook.yaml`)
- Multi-format input detection (JSON / CSV auto-detect)
- Customer-level data batching at scale
- Post-processing part-file merger for clean single-file output

## Architecture

```
S3 Bronze (raw data)
        │
        ▼
  AWS Glue Job (glue_job.py)
        │
        ├─ SparkDataCollectorTransform (main_glue.py)
        │       ├─ Format detection
        │       ├─ Rule-based cleaning (rulebook.yaml)
        │       ├─ Deduplication, imputation, datetime conversion
        │       └─ Customer batching
        │
        └─ Part File Merger
                └─ Merges Spark part files → single output files
                        │
                        ▼
              S3 Silver (processed data)
```

## Files

| File | Description |
|------|-------------|
| `glue_job.py` | AWS Glue entry point, orchestrates the pipeline |
| `main_glue.py` | Core `SparkDataCollectorTransform` class |
| `rulebook.yaml` | Declarative cleaning and output rules |
| `run_merger_local.py` | Standalone local utility for merging Spark part files |

## Important Notes

> **This project will not run out of the box.**

It was extracted from a larger pipeline and requires the following to function:

- An active **AWS Glue** environment with appropriate IAM roles
- **S3 buckets** configured for bronze (input) and silver (output) layers
- Input data files uploaded to S3 in the expected format (see `rulebook.yaml` for naming conventions)
- The `rulebook.yaml` uploaded to a config S3 bucket
- `main_glue.py` and `glue_job.py` zipped and uploaded as a Glue Python library

## Design Decisions

### Single-file Glue Job

Although the transformation logic could be split into multiple modules, the project intentionally keeps the Glue entrypoint self-contained.

This simplifies:

- AWS Glue deployment
- Packaging dependencies
- Local debugging
- Job maintenance

The transformation logic is still organized into isolated functions to keep the file maintainable while avoiding unnecessary deployment complexity.

Refer to the setup guide at the bottom of `glue_job.py` for full AWS Console configuration steps.

## Data Privacy

The dataset used in the original pipeline is **private and confidential**. No real data, credentials, bucket names, or account identifiers are included in this repository. All AWS resource references use placeholder values (e.g., `s3://YOUR-BUCKET/...`).

## Customization

To adapt this pipeline to your own use case, you will need to:

1. Update `rulebook.yaml` to match your dataset's field names and cleaning requirements
2. Configure AWS Glue job parameters with your actual S3 paths
3. Adjust the schema expectations in `main_glue.py` to match your data structure
4. Set appropriate IAM permissions for S3 and CloudWatch access

## Tech Stack

- **AWS Glue** (PySpark runtime)
- **Apache Spark** (PySpark)
- **Amazon S3**
- **Python 3** / `boto3` / `pandas` / `pyyaml`
