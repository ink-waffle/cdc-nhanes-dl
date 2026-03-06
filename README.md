# nhanes-dl

Download and process the entire [NHANES](https://www.cdc.gov/nchs/nhanes/) dataset from the CDC into analysis-ready Parquet files.

## What it does

1. **Download** — scrapes the CDC manifest and downloads all XPT (SAS transport) files
2. **Convert** — converts XPT files to Parquet (zstd-compressed)
3. **Metadata** — scrapes table categories and descriptions from CDC
4. **Combine** — stacks rows across survey cycles into one Parquet per base table, with human-readable column names
5. **Generate Types** — produces [pandera](https://pandera.readthedocs.io/) `DataFrameModel` schemas organized by category

All steps are idempotent — safe to interrupt and re-run.

## Install

```bash
pip install .
```

Or for development:

```bash
pip install -e .
```

## Usage

Run the full pipeline:

```bash
nhanes-dl
```

### Options

```
-o, --output DIR       Output directory (default: data/nhanes)
-w, --workers N        Parallel workers for download/convert (default: 8)
--only STEP            Run only one step: download, convert, metadata, combine, types
--skip-download        Skip downloading XPT files
--skip-convert         Skip XPT-to-Parquet conversion
--skip-metadata        Skip metadata scraping
--skip-combine         Skip per-table combination
--skip-types           Skip pandera schema generation
--import-prefix PREFIX Python import prefix for generated types (default: relative imports)
```

### Examples

```bash
# Download + convert only (no metadata/combine/types)
nhanes-dl --skip-metadata --skip-combine --skip-types

# Just regenerate types from existing tables
nhanes-dl --only types --import-prefix data.nhanes.types

# Use a custom output directory with more workers
nhanes-dl -o ./nhanes-data -w 16
```

### Individual scripts

Each step can also be run standalone:

```bash
python nhanes-dl/download.py -o data/nhanes
python nhanes-dl/metadata.py -o data/nhanes
python nhanes-dl/combine.py -i data/nhanes/parquet -o data/nhanes
python nhanes-dl/generate_types.py -i data/nhanes/nhanes_tables -o data/nhanes/types
```

## Output structure

```
data/nhanes/
├── xpt/                        # Raw XPT files by cycle
│   ├── 1999-2000/
│   ├── 2001-2002/
│   └── ...
├── parquet/                    # Converted Parquet files by cycle
│   ├── 1999-2000/
│   └── ...
├── nhanes_tables/              # Combined per-table Parquet files
│   ├── DEMO — Demographics.parquet
│   ├── BMX — Body Measures.parquet
│   └── ...
├── types/                      # Generated pandera schemas
│   ├── demographics/
│   ├── laboratory/
│   └── ...
├── table_categories.json       # Table → category mapping
└── table_descriptions.json     # Table → description mapping
```

## Requirements

Python 3.11+
