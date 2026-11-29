# Homework 03 — Data Analysis with PySpark

Purchase analysis using PySpark DataFrames: data cleaning, joins, aggregation
and spending distribution for users aged 18–25.

## Run

Environment: WSL Ubuntu, Python 3.11, Spark/PySpark 3.5.10 and OpenJDK 11.

From the VS Code PowerShell terminal in this repository:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\run_wsl.ps1
```

The WSL paths to Spark and Python are configured in `run_wsl.ps1`.

Alternatively, with Python 3.11 and Java 11 installed, run directly from Linux/WSL:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python main.py
```

Paths are resolved relative to `main.py`. Each run prints `df.show()` output and
saves it under `output/`, alongside CSVs of the results.

## Assignment stages

| Stage | Implementation | Evidence |
| --- | --- | --- |
| 1 | Load three CSV files into separate DataFrames with explicit schemas | [Output](output/p1_loaded.txt), [users](screenshots/p1_loaded_01.png), [purchases](screenshots/p1_loaded_02.png), [products](screenshots/p1_loaded_03.png) |
| 2 | Apply `dropna(how="any")` to each DataFrame | [Output](output/p2_cleaned.txt), [counts](screenshots/p2_cleaned_01.png), [users](screenshots/p2_cleaned_02.png), [purchases](screenshots/p2_cleaned_03.png), [products](screenshots/p2_cleaned_04.png) |
| 3 | Sum `quantity * price` by product category | [Output](output/p3_category_totals.txt), [screenshot](screenshots/p3_category_totals_01.png) |
| 4 | Sum spending by category for ages 18–25, inclusive | [Output](output/p4_age_18_25_totals.txt), [screenshot](screenshots/p4_age_18_25_totals_01.png) |
| 5 | Divide category spending by total spending for ages 18–25; multiply by 100 and round to two decimal places | [Output](output/p5_age_18_25_shares.txt), [screenshot](screenshots/p5_age_18_25_shares_01.png) |
| 6 | Select the three categories with the highest spending share | [Output](output/p6_top3_categories.txt), [screenshot](screenshots/p6_top3_categories_01.png) |

Stages 1–2 show the first 20 rows of each DataFrame. Stages 3–6 show every result row.
Prices use `DecimalType` to preserve exact monetary amounts. Purchases and products
are joined by `product_id`; the age analysis also joins cleaned users by `user_id`.
Ranking uses spending before percentage rounding, with category name as a tie-breaker.
If total spending is zero, the percentage is null because the ratio is undefined.

## Results

| Dataset | Before cleaning | After cleaning | Removed |
| --- | ---: | ---: | ---: |
| users | 100 | 95 | 5 |
| purchases | 200 | 195 | 5 |
| products | 50 | 47 | 3 |

Total spending for ages 18–25: **1207.60**.

| Category | Spending, all ages | Spending, ages 18–25 | Share, ages 18–25 |
| --- | ---: | ---: | ---: |
| Home | 1523.50 | 361.10 | 29.90% |
| Sports | 1802.50 | 310.50 | 25.71% |
| Electronics | 1174.80 | 249.60 | 20.67% |
| Clothing | 790.30 | 245.00 | 20.29% |
| Beauty | 459.90 | 41.40 | 3.43% |

Top three: **Home, Sports, Electronics**.

## Input sources

The assignment's purchase/product link labels are reversed. The downloaded files
are stored according to their actual CSV headers:

- [users.csv](https://drive.google.com/file/d/1GN8o8vYP8LLj3A0UWkvbgnf0YjcF3PkV/view)
- [purchases.csv](https://drive.google.com/file/d/1cDLTc0KYQfnsDWHLR0cJkF5puBpAo2Uh/view)
- [products.csv](https://drive.google.com/file/d/1im5cGVl1z8ejypTyNJZSQ2lqMGh6tTFN/view)

The code checks CSV headers before loading to prevent accidental file mix-ups.
