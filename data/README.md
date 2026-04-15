# Data Directory

This directory contains all data zones for the pipeline. These directories are intentionally excluded from version control (git) due to their large size.

## Directory Structure

- **landing_zone/** - Raw data from external sources
- **formatted_zone/** - Standardized data with consistent schemas
- **trusted_zone/** - Cleaned and validated data
- **exploitation_zone/** - Enriched data with Wikidata integration

## Recreating the Data

To populate these directories with data, run:

```bash
python exec.py
```
This will execute the full pipeline and create all necessary data files.