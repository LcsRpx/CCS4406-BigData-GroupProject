import pandas as pd

# Read both Excel sheets
df = pd.read_excel(
    "01_dataset_storage/online_retail_II.xlsx",
    sheet_name=None
)

# Combine both years
combined = pd.concat(df.values(), ignore_index=True)

# Save as CSV
combined.to_csv(
    "01_dataset_storage/online_retail_II.csv",
    index=False
)

print("Conversion successful!")
print("Total records:", len(combined))