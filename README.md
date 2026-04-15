# Barcelona Neighborhood Analysis Pipeline

A data engineering pipeline that integrates, processes, and analyzes urban data from Barcelona at the neighborhood level. It combines real estate listings, traffic accidents, and commercial census data from multiple sources, enriching them with Wikidata semantic metadata to enable unified analysis across all datasets.

## What This Project Does

This pipeline solves a common data engineering challenge: **how to integrate and analyze urban data from disparate sources that use different naming conventions and formats**.

It ingests raw data from three independent sources (Kaggle, Barcelona Open Data APIs, and Wikidata), standardizes the schemas using Apache Spark, validates and cleans the data, and then performs fuzzy string matching against Wikidata to create a unified neighborhood identifier. The result is a clean, enriched dataset ready for machine learning and business intelligence.

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     DATA SOURCES                             │
├─────────────────┬──────────────────┬────────────────────────┤
│   Idealista     │  Accidents API   │  Commercial Census API │
│   (Kaggle)      │  (Open Data BCN) │  (Open Data BCN)       │
└────────┬────────┴────────┬─────────┴────────┬───────────────┘
         │                 │                   │
         ▼                 ▼                   ▼
┌─────────────────────────────────────────────────────────────┐
│                   LANDING ZONE (Raw)                         │
│              Parquet files with raw data                     │
└────────────────────────┬────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│              FORMATTED ZONE (Spark + DuckDB)                 │
│         Schema standardization & type conversion             │
└────────────────────────┬────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│               TRUSTED ZONE (Clean Data)                      │
│         Data validation, filtering & deduplication           │
└────────────────────────┬────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│           EXPLOITATION ZONE (Wikidata Enriched)             │
│    Semantic matching, fuzzy logic & aggregated analytics    │
└─────────────────────────────────────────────────────────────┘
```

## Features

- Multi-source data ingestion from Kaggle and Barcelona Open Data APIs
- Apache Spark for distributed data processing
- DuckDB for fast analytical storage
- Wikidata integration with fuzzy matching for neighborhood disambiguation
- Machine Learning ready datasets with feature engineering
- Automated caching for API responses and intermediate results
- Incremental updates with date-based versioning

## Prerequisites

- Python 3.10 or higher
- Java JDK 11 or higher (required for PySpark)
- Apache Spark 3.x (installed automatically via pip)

## Installation

### 1. Clone the repository

```bash
git clone https://github.com/yourusername/barcelona-neighborhood-analysis-pipeline.git
cd barcelona-neighborhood-analysis-pipeline
```

### 2. Create virtual environment

```bash
python -m venv .venv

# Windows
.venv\Scripts\activate

# Linux/Mac
source .venv/bin/activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure Kaggle API (for Idealista dataset)

Create `~/.kaggle/kaggle.json` with your API credentials:

```json
{
  "username": "your-kaggle-username",
  "key": "your-kaggle-api-key"
}
```

Get your API key from [Kaggle Account Settings](https://www.kaggle.com/settings).

## Usage

### Run Complete Pipeline

```bash
python exec.py
```

This will execute all stages in sequence:
1. Data Collection - Downloads and updates from all sources
2. Formatting - Standardizes schemas with Spark
3. Trusted Processing - Cleans and validates data
4. Exploitation - Enriches with Wikidata

### Run Individual Stages

```bash
# Data ingestion only
python src/data_collector.py

# Formatting only (requires Spark)
python src/formatting.py

# Trusted zone processing
python src/trusted.py

# Exploitation and enrichment
python src/exploitation.py
```

### Analysis and Machine Learning

```bash
# Unified dataset generation
python src/unificacio.py

# Machine learning analysis
python src/analysis.py
```

## Project Structure

```
barcelona-neighborhood-analysis-pipeline/
├── src/                          # Source code
│   ├── data_collector.py         # Data ingestion from APIs
│   ├── formatting.py             # Spark schema standardization
│   ├── trusted.py                # Data cleaning & validation
│   ├── exploitation.py           # Wikidata enrichment
│   ├── unificacio.py             # Unified dataset generation
│   └── analysis.py               # ML analysis & modeling
├── data/                         # Data zones (not tracked in git)
│   ├── landing_zone/             # Raw data
│   ├── formatted_zone/           # Standardized data
│   ├── trusted_zone/             # Clean data
│   └── exploitation_zone/        # Enriched data
├── reports/                      # Analysis outputs
│   ├── figures/                  # Visualization outputs
│   ├── barri_kpis.csv           # Neighborhood KPIs
│   ├── feature_importance.csv   # ML feature importance
│   ├── ml_metrics.json          # Model performance metrics
│   └── summary.md               # Analysis summary
├── config/                       # Configuration files
│   └── config.example.yaml      # Configuration template
├── requirements.txt              # Python dependencies
├── exec.py                       # Pipeline orchestrator
└── README.md                     # This file
```

## Data Sources

| Dataset | Source | Access Method | Join Key |
|---------|--------|---------------|----------|
| Commercial Census | Open Data BCN | CKAN API | Neighborhood name |
| Real Estate Listings | Kaggle (Idealista) | Kaggle API | Neighborhood name |
| Traffic Accidents | Open Data BCN | CKAN API | Neighborhood name |
| Neighborhood Metadata | Wikidata | SPARQL API | QID / Fuzzy match |

## Analysis Outputs

The pipeline generates:

- Gold Standard Tables - Enriched data with Wikidata IDs
- Neighborhood KPIs - Aggregated metrics per district
- Feature Importance - ML-driven feature rankings
- Performance Metrics - Model accuracy and classification reports
- Visualizations - Charts and maps in `reports/figures/`

## Wikidata Integration

The project uses fuzzy string matching (TheFuzz library) to match neighborhood names across datasets:

- Retrieves official names, aliases, and district mappings from Wikidata
- Applies token-set ratio matching with 94% similarity threshold
- Caches results locally to avoid redundant API calls
- Falls back to latest cache on network failures

## Configuration

### Environment Variables

Optional environment variables:

```bash
JAVA_HOME=/path/to/java        # Required for PySpark
SPARK_HOME=/path/to/spark      # Optional, uses venv Spark by default
```

### Pipeline Parameters

Edit `exec.py` to customize:
- Pipeline stages execution order
- Spark configuration (local[*], memory)
- Python executable paths

## Data Quality

The trusted zone implements:

- Validation rules - Positive prices, areas, valid coordinates
- Deduplication - Removes duplicate records
- Null handling - Filters records with missing critical fields
- Consistency checks - Cross-validates neighborhood names
- Similarity scoring - Reports match confidence levels

## Sample Output

```
Processing trusted_idealista...
gold_idealista: 68/73 files (Maintained with score >= 94)

Processing trusted_accidents...
gold_accidents: 71/73 files (Maintained with score >= 94)

Gold Zone completed.
```

## Contributing

Contributions are welcome. Please follow these steps:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

For detailed guidelines, see [CONTRIBUTING.md](CONTRIBUTING.md).

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Academic Context

This project was developed as part of the Big Data Analytics course. It demonstrates:

- Data lakehouse architecture patterns
- Multi-source data integration
- Semantic data enrichment
- End-to-end pipeline orchestration
- Machine learning readiness

## Contact

For questions or collaboration:
- Open an issue in this repository
- Contact: your-email@example.com

## Acknowledgments

- Open Data Barcelona for providing open urban data APIs
- Wikidata for semantic neighborhood metadata
- Idealista for real estate data via Kaggle
- Apache Spark and DuckDB communities for excellent tools

---

If you find this project useful, please give it a star.
