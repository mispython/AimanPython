
#!/usr/bin/env python3

import pandas as pd
from pathlib import Path

# ============================================================
# INPUT PATHS
# ============================================================

DATASETS = {
    "MAIN_FD (INTG)": Path(
        "/sas/deposit/dwh/integration/intg_dp_acct_fd_d15.sas7bdat"
    ),

    "FD (ENRH)": Path(
        "/sas/deposit/dwh/enrichment/enrh_dp_fd_cert_d15.sas7bdat"
    ),

    "CURRENT (INTG)": Path(
        "/sas/deposit/dwh/integration/intg_dp_acct_current_d15.sas7bdat"
    ),

    "SAVING (INTG)": Path(
        "/sas/deposit/dwh/integration/intg_dp_acct_saving_d15.sas7bdat"
    ),

    "LNNOTE (ENRH)": Path(
        "/sas/ln/dwh/enrichment/enrh_ln_note_d15.sas7bdat"
    ),
}

# ============================================================
# READ DATASET COLUMNS
# ============================================================

def main():

    print("=" * 80)
    print("EIBMLIQI - ENRH & INTG DATASET COLUMN INVENTORY")
    print("=" * 80)

    for name, file_path in DATASETS.items():

        print(f"\n{'=' * 80}")
        print(f"Dataset : {name}")
        print(f"File    : {file_path}")
        print("=" * 80)

        if not file_path.exists():
            print("[ERROR] File not found.")
            continue

        try:
            reader = pd.read_sas(
                file_path,
                format="sas7bdat",
                encoding="latin1",
                chunksize=1
            )

            chunk = next(reader, None)

            if chunk is None:
                print("[WARNING] Dataset is empty.")
                continue

            columns = chunk.columns.tolist()

            print(f"Total columns: {len(columns)}\n")

            for position, column in enumerate(columns, start=1):
                print(f"{position:03d}. {column}")

            del chunk
            reader.close()

        except Exception as e:
            print(f"[ERROR] Unable to read dataset: {e}")

    print("\n" + "=" * 80)
    print("COLUMN INVENTORY COMPLETED")
    print("=" * 80)


if __name__ == "__main__":
    main()
