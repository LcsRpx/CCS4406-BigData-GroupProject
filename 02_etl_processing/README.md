# CCS4406 · Member 2 · ETL and data processing

The pipeline reads Online Retail II transactions from MongoDB Atlas and builds two tables for sales analysis and demand forecasting. PyMongo streams the eight original fields from `ccs4406_bigdata.raw_transactions` to a temporary CSV, excluding MongoDB's generated `_id`. PySpark processes this file locally. The script removes the temporary copy after the run. It uses read-only access to Atlas and saves the outputs locally.

## Run from this directory

The project run used Windows, Python 3.12, Java 17 and PySpark 3.5.5. Check that Java is on PATH. Ask the database owner to allow your network and provide the authorised database login privately. The scripts use the group's member2 account and prompt for the password in the terminal. Keep credentials and datasets out of Git.

```powershell
java -version
python -m pip install -r requirements.txt
python mongo_etl.py
python verify_output.py
```

Each ETL run writes to a new `mongo_results/<timestamp>/` folder. The verifier checks the latest run by default. To verify another run, pass its directory as an argument. A V2 match means the summary metrics and both CSV file checksums match the original handoff. If the source changes, review any differences before updating the shared files.

For an optional source check, place the original `online_retail_II.csv` next to the scripts and run `python compare_sources.py`. It compares all eight fields, normalising number and timestamp formats and retaining duplicate counts. This check requires a separate read of the collection.

## Processing rules and reference counts

| Stage | Rows |
| --- | ---: |
| Raw transactions | 1,067,371 |
| Repeated rows removed | 34,335 |
| Cancellations or nonpositive quantities excluded | 22,497 |
| Nonpositive prices excluded | 2,626 |
| Non-merchandise and test lines excluded | 4,636 |
| Retained sales lines | 1,003,277 |

Duplicate detection uses all eight source fields. Identical lines are assumed to be repeats because there is no unique source line ID. The remaining filters run in the order shown. Blank customer IDs remain blank so anonymous purchases count toward total sales. Use `HasCustomerID` to select identified customers.

## Outputs for analytics and the dashboard

- `cleaned_transactions.csv` holds one row per retained invoice line. TotalPrice equals Quantity times Price. Count distinct invoices for orders. Preserve StockCode as text. DayOfWeek runs from Monday (1) to Sunday (7).
- `daily_sales.csv` aggregates quantities, gross sales, distinct invoices and distinct products over 739 calendar dates. The 135 dates without qualifying records have blank measures and HasSalesRecords=false. Keep them in the calendar when creating lags.
- `quality_summary.json` records source counts, exclusions and totals. The reference run contains 39,516 invoices, 4,893 products and 11,187,981 units.

The shared CSVs in the group Drive folder `02_Processed_Dataset` matched the Atlas run against the V2 reference. No database write is part of this script. Members 3 and 4 can use the CSVs directly.

Gross sales exclude negative reversal entries, so they measure sales before refunds. Review large reversed purchases on 2011-01-18 and 2011-12-09 before forecasting. The final day is partial. Split training and test data by time and avoid predictors unavailable on the forecast date.
