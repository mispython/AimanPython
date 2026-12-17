
import polars as pl
from pathlib import Path

# --------------------------------------------------
# PATH
# --------------------------------------------------
INPUT_FILE = Path(r"C:\Users\aiman\Desktop\SAS_Python_Migration\DUMMY\input.parquet")
OUTPUT_FILE = Path(r"C:\Users\aiman\Desktop\SAS_Python_Migration\DUMMY\output.parquet")

# --------------------------------------------------
# CONVERT SAS DATE TO YYYY-MM-DD
# --------------------------------------------------
df = pl.read_parquet(INPUT_FILE)

df = df.with_columns(
    pl.when(pl.col("REPTDATE").is_not_null())
    .then(
        pl.date(1960, 1, 1) +
        pl.duration(days=pl.col("REPTDATE").cast(pl.Int64))
    )
    .otherwise(None)
    .alias("REPTDATE")
)

# --------------------------------------------------
# SAVE OUTPUT
# --------------------------------------------------
df.write_parquet(OUTPUT_FILE)

print("Conversion completed successfully.")
print(df.select("REPTDATE").head(10))
print(f"Output saved to: {OUTPUT_FILE}")
