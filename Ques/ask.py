import pandas as pd

file_path = "your_file.parquet"

# 1. Read the Parquet file
df = pd.read_parquet(file_path)

# 2. Keep only rows where REPTDATE is NOT 2026-11-30
target_date = pd.to_datetime("2026-11-30").date()
df = df[pd.to_datetime(df["REPTDATE"]).dt.date != target_date]

# 3. Overwrite the original Parquet file
df.to_parquet(file_path, index=False)

print("Rows for 2026-11-30 have been deleted.")
