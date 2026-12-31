# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a personal finance management tool called "pandacount" that processes bank statement CSV files and categorizes transactions. The main script is `panda.py` which imports bank statements, applies automatic categorization, and manages financial data in DuckDB (`pandacount.duckdb`).

## Authoritative Spec

`docs/superpowers/specs/2026-07-04-kategorisierung-design.html` is the authoritative spec for
categorization, taxonomy, and reporting — it applies to both humans and agents. In case of conflicts
between this file and the spec, the spec wins.

Design specs in `docs/superpowers/specs/` are single self-contained HTML files (light/dark, no external
assets) for humans and agents alike. Keep every decision, invariant and open point in them, so that no
separate Markdown version is needed: when one replaces a Markdown spec, delete the Markdown file. Reference
each new spec from this file or the relevant skill.

## Core Architecture

- **Main script**: `panda.py` - CLI tool built with Typer for importing and categorizing bank transactions
- **Data storage**: `pandacount.duckdb` - DuckDB database with all transactions (fingerprint-deduplicated); legacy YAML files (`pandacount*.yml`) are historical
- **Analysis notebook**: `panda_scratch.ipynb` - Jupyter notebook for financial analysis and reporting
- **Input data**: `kontoauszüge/` directory contains bank statement CSV files (ISO-8859-1 encoded)
- **Rules as data**: `rules.yml` (categorization rules, git-versioned) + `rules.py` (loader, validation against closed top-level list, matching) + `normalize.py` (party_norm/merchant, whitespace squashing). Conditional special cases live as Python functions in `panda.py` (`apply_special_rules`) — intentionally no separate DSL.
- **Categorization sessions**: quarterly via skill `.claude/skills/kategorisieren/SKILL.md`; individual cases via `./panda.py set-manual <fingerprint> <category>`.

## Key Components

### Transaction Processing Pipeline
1. **CSV Import** (`to_raw_df`): Parses bank CSV files with German date format and ISO-8859-1 encoding
2. **Account Mapping** (`get_account`): Maps IBAN numbers to account names (common, giro, gesa, extra, extra-common)
3. **Categorization** (`categorize_df`): Applies rules from `rules.yml` (via `rules.py`) plus Python special cases (`apply_special_rules`)
4. **Transfer Categorization** (`transfer_categorize`): Identifies internal transfers between accounts
5. **Final Category Assignment** (`add_cat`): Merges automatic and manual categories

### Data Structure
- **Core fields**: account, book_date, valuta_date, party, book_text, purpose, amount, balance
- **Categories**: Hierarchical using `::` separator (e.g., `kinder::kleidung`, `mobilitaet::auto`)
- **Accounts**: 5 different bank accounts mapped by IBAN
- **Transfer tracking**: Separate transfer_category field for internal movements

## Development Commands

### Essential Commands
```bash
# Install dependencies
poetry install

# Import new bank statements
./panda.py ing-import <csv_file1> <csv_file2> ...

# Re-categorize existing data
./panda.py categorize

# Code quality
black panda.py --line-length 100
flake8 panda.py
mypy panda.py

# Analysis
jupyter lab panda_scratch.ipynb

# Tests
.venv/pandacount-3.13.7/bin/python -m pytest tests/ -v

# Manual single categorization
./panda.py set-manual <fingerprint> <category>
```

### Environment Setup
- Uses mise for Python version management (3.13.7)
- Virtual environment in `.venv/pandacount-3.13.7`
- Poetry for dependency management

## Categorization System

Categorization rules are defined in `rules.yml` and validated/matched via `rules.py`. The system supports
a closed list of 15 top-level categories:

- **Top-level categories**: einnahmen, wohnen, einkaufen, kinder, mobilitaet, gesundheit, versicherung, 
  freizeit, urlaub, arbeit, persoenlich, finanzen, sparen + (special) intern, sonstiges

Example categories (second level and below are free-form):
- **Income**: `einnahmen::gehalt::andreas`, `einnahmen::gehalt::gesa`, `einnahmen::dividende`
- **Housing**: `wohnen::rate`, `wohnen::strom`, `wohnen::putzen`, `wohnen::gez`
- **Children**: `kinder::kleidung`, `kinder::sport`, `kinder::reiten`
- **Savings**: `sparen::depot-paula`
- **Mobility**: `mobilitaet::auto`, `mobilitaet::bahn`, `mobilitaet::fliegen`
- **Health**: `gesundheit::pkv-gesa`, `gesundheit::vorleistung`
- **And more hierarchical categories under other top-levels**

## Important Notes

- Bank statements must be in German CSV format with specific column headers
- Date parsing uses `dayfirst=True` for German date format (DD.MM.YYYY)
- Amounts use German number format (dots as thousands separator, comma as decimal)
- The system expects specific IBAN numbers mapped to account names
- Manual category overrides are supported via `category_manual` field

## File Encoding

- CSV files: ISO-8859-1 encoding (German bank export standard)
- Python files: UTF-8 encoding
- YAML files: UTF-8 with unicode support enabled