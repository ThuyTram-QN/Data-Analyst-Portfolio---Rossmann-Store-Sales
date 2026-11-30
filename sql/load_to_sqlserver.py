
import pandas as pd
from pathlib import Path
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# ==================================================
# 1. PROJECT PATH
# ==================================================
PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_DIR / "data" / "processed"
STORE_FILE = DATA_DIR / "dim_store_cleaned.csv"

if not STORE_FILE.exists():
    raise FileNotFoundError(
        f"Không tìm thấy file dữ liệu: {STORE_FILE}"
    )

# ==================================================
# 2. SQL SERVER CONNECTION
# ==================================================
connection_string = (
    "DRIVER={ODBC Driver 18 for SQL Server};"
    "SERVER=THUYTRAM\\SQLEXPRESS;"
    "DATABASE=rossmann_dw;"
    "Trusted_Connection=yes;"
    "TrustServerCertificate=yes;"
)

connection_url = URL.create(
    "mssql+pyodbc",
    query={"odbc_connect": connection_string}
)

engine = create_engine(
    connection_url,
    fast_executemany=True
)

# ==================================================
# 3. READ DATA
# ==================================================
print("=" * 55)
print("LOADING DIM_STORE")
print("=" * 55)

dim_store = pd.read_csv(STORE_FILE)

print("Original rows:", len(dim_store))
print("Original columns:", dim_store.columns.tolist())

# ==================================================
# 4. RENAME COLUMNS
# ==================================================
dim_store = dim_store.rename(columns={
    "Store": "store_id",
    "StoreType": "store_type",
    "Assortment": "assortment",
    "AssortmentLabel": "assortment_label",
    "CompetitionDistance": "competition_distance",
    "Is_CompDistance_Imputed": "is_comp_distance_imputed",
    "CompetitionOpenSinceMonth": "competition_open_since_month",
    "CompetitionOpenSinceYear": "competition_open_since_year",
    "Promo2": "promo2",
    "Promo2SinceWeek": "promo2_since_week",
    "Promo2SinceYear": "promo2_since_year",
    "PromoInterval": "promo_interval",
    "Is_Full_History_Store": "is_full_history_store"
})

# ==================================================
# 5. CHECK COLUMNS
# ==================================================
expected_columns = [
    "store_id",
    "store_type",
    "assortment",
    "assortment_label",
    "competition_distance",
    "is_comp_distance_imputed",
    "competition_open_since_month",
    "competition_open_since_year",
    "promo2",
    "promo2_since_week",
    "promo2_since_year",
    "promo_interval",
    "is_full_history_store"
]

if set(dim_store.columns) != set(expected_columns):
    missing = set(expected_columns) - set(dim_store.columns)
    extra = set(dim_store.columns) - set(expected_columns)

    raise ValueError(
        f"Column mismatch!\n"
        f"Missing columns: {missing}\n"
        f"Extra columns: {extra}"
    )

# Reorder columns to match SQL table
dim_store = dim_store[expected_columns]

# ==================================================
# 6. DATA CLEANING & TYPE CONVERSION
# ==================================================

# Replace missing PromoInterval with "None"
dim_store["promo_interval"] = (
    dim_store["promo_interval"]
    .fillna("None")
    .astype(str)
    .str.strip()
)

# Convert integer columns while preserving NULL
integer_columns = [
    "store_id",
    "is_comp_distance_imputed",
    "competition_open_since_month",
    "competition_open_since_year",
    "promo2",
    "promo2_since_week",
    "promo2_since_year",
    "is_full_history_store"
]

for col in integer_columns:
    dim_store[col] = pd.to_numeric(
        dim_store[col],
        errors="coerce"
    ).astype("Int64")

# Convert decimal column
dim_store["competition_distance"] = pd.to_numeric(
    dim_store["competition_distance"],
    errors="coerce"
)

# ==================================================
# 7. DATA QUALITY CHECKS
# ==================================================

# Check duplicate Store ID
if dim_store["store_id"].duplicated().any():
    raise ValueError("Duplicate store_id detected!")

# Check primary key NULL
if dim_store["store_id"].isna().any():
    raise ValueError("store_id contains NULL!")

# Check NOT NULL columns
not_null_columns = [
    "store_id",
    "store_type",
    "assortment",
    "assortment_label",
    "competition_distance",
    "is_comp_distance_imputed",
    "promo2",
    "promo_interval",
    "is_full_history_store"
]

for col in not_null_columns:
    if dim_store[col].isna().any():
        raise ValueError(
            f"Column {col} contains NULL values!"
        )

# Check expected row count
if len(dim_store) != 1115:
    raise ValueError(
        f"Expected 1115 rows, found {len(dim_store)}"
    )

print("\nDATA QUALITY CHECK")
print("-" * 40)
print("Total rows:", len(dim_store))
print("Duplicate Store ID:",
      dim_store["store_id"].duplicated().sum())
print("Missing PromoInterval:",
      dim_store["promo_interval"].isna().sum())
print("Unique Store ID:",
      dim_store["store_id"].nunique())

print("\nPromoInterval distribution:")
print(dim_store["promo_interval"].value_counts())

# ==================================================
# 8. LOAD DATA INTO SQL SERVER
# ==================================================
try:
    with engine.begin() as conn:

        existing_count = conn.execute(
            text("SELECT COUNT(*) FROM dbo.dim_store")
        ).scalar()

        if existing_count > 0:
            raise RuntimeError(
                f"dbo.dim_store already contains "
                f"{existing_count} rows. "
                "Loading stopped to prevent duplicates."
            )

        print("\nInserting data into SQL Server...")

        dim_store.to_sql(
            name="dim_store",
            con=conn,
            schema="dbo",
            if_exists="append",
            index=False,
            chunksize=100,
            method=None
        )

    print("Data insertion completed!")

    # ==================================================
    # 9. VALIDATE IMPORTED DATA
    # ==================================================
    with engine.connect() as conn:

        count = conn.execute(
            text("SELECT COUNT(*) FROM dbo.dim_store")
        ).scalar()

        print("\nIMPORT VALIDATION")
        print("-" * 40)
        print("Expected rows:", len(dim_store))
        print("Imported rows:", count)

        if count == 1115:
            print("\nDIM_STORE IMPORT SUCCESSFUL!")
        else:
            print("\nWARNING: Row count mismatch!")

except Exception as e:
    print("\nIMPORT FAILED!")
    print("Error:", str(e))
    raise

finally:
    engine.dispose()
