
import pandas as pd
from pathlib import Path
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# ==================================================
# 1. PROJECT PATH
# ==================================================
PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_DIR / "data" / "processed"

FACT_FILE = DATA_DIR / "fact_sales_cleaned.csv"

if not FACT_FILE.exists():
    raise FileNotFoundError(
        f"Không tìm thấy file dữ liệu: {FACT_FILE}"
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
# 3. READ SOURCE DATA
# ==================================================
print("=" * 55)
print("LOADING DIM_DATE")
print("=" * 55)

# Only read the columns needed to build DIM_DATE
fact_date = pd.read_csv(
    FACT_FILE,
    usecols=["Date", "DayOfWeek"]
)

print("Source rows:", len(fact_date))

# ==================================================
# 4. DATA CLEANING
# ==================================================

# Convert Date to datetime
fact_date["Date"] = pd.to_datetime(
    fact_date["Date"],
    errors="coerce"
)

if fact_date["Date"].isna().any():
    raise ValueError("Date contains NULL or invalid values!")

# Normalize date to remove time component
fact_date["Date"] = fact_date["Date"].dt.normalize()

# Check DayOfWeek
fact_date["DayOfWeek"] = pd.to_numeric(
    fact_date["DayOfWeek"],
    errors="coerce"
)

if fact_date["DayOfWeek"].isna().any():
    raise ValueError("DayOfWeek contains NULL or invalid values!")

if not fact_date["DayOfWeek"].between(1, 7).all():
    raise ValueError("DayOfWeek must be between 1 and 7!")

# Check consistency of DayOfWeek within each date
weekday_counts = (
    fact_date.groupby("Date")["DayOfWeek"].nunique()
)

if (weekday_counts > 1).any():
    raise ValueError(
        "A date has multiple DayOfWeek values!"
    )

# Check DayOfWeek against actual calendar
calculated_weekday = (
    fact_date["Date"].dt.dayofweek + 1
)

if not (
    fact_date["DayOfWeek"].astype(int)
    == calculated_weekday
).all():
    raise ValueError(
        "DayOfWeek does not match the actual calendar date!"
    )

# ==================================================
# 5. CREATE DIM_DATE
# ==================================================

# Keep one record per unique date
dim_date = (
    fact_date[["Date"]]
    .drop_duplicates()
    .sort_values("Date")
    .reset_index(drop=True)
)

# Create date attributes
dim_date["date_id"] = dim_date["Date"].dt.date

dim_date["day_of_week"] = (
    dim_date["Date"].dt.dayofweek + 1
)

dim_date["day_name"] = (
    dim_date["Date"].dt.day_name()
)

dim_date["year"] = (
    dim_date["Date"].dt.year
)

dim_date["month"] = (
    dim_date["Date"].dt.month
)

dim_date["year_month"] = (
    dim_date["Date"].dt.strftime("%Y-%m")
)

dim_date["day"] = (
    dim_date["Date"].dt.day
)

dim_date["quarter"] = (
    dim_date["Date"].dt.quarter
)

# ISO week number
dim_date["week_of_year"] = (
    dim_date["Date"].dt.isocalendar().week.astype(int)
)

# Monday = 0, Sunday = 6
dim_date["is_weekend"] = (
    dim_date["Date"].dt.dayofweek >= 5
).astype(int)

# Select columns in the same order as SQL Server
dim_date = dim_date[
    [
        "date_id",
        "day_of_week",
        "day_name",
        "year",
        "month",
        "year_month",
        "day",
        "quarter",
        "week_of_year",
        "is_weekend"
    ]
]

# ==================================================
# 6. DATA QUALITY CHECKS
# ==================================================

print("\nDATA QUALITY CHECK")
print("-" * 40)

print("Total unique dates:", len(dim_date))
print(
    "Duplicate date_id:",
    dim_date["date_id"].duplicated().sum()
)

print(
    "Missing values:",
    dim_date.isna().sum().sum()
)

print(
    "Date range:",
    dim_date["date_id"].min(),
    "to",
    dim_date["date_id"].max()
)

if len(dim_date) != 942:
    raise ValueError(
        f"Expected 942 dates, found {len(dim_date)}"
    )

if dim_date["date_id"].duplicated().any():
    raise ValueError("Duplicate date_id detected!")

if dim_date.isna().any().any():
    raise ValueError("DIM_DATE contains NULL values!")

# ==================================================
# 7. LOAD DATA INTO SQL SERVER
# ==================================================

try:
    with engine.begin() as conn:

        # Check existing records
        existing_count = conn.execute(
            text("SELECT COUNT(*) FROM dbo.dim_date")
        ).scalar()

        if existing_count > 0:
            raise RuntimeError(
                f"dbo.dim_date already contains "
                f"{existing_count} rows. "
                "Loading stopped to prevent duplicates."
            )

        print("\nInserting data into SQL Server...")

        dim_date.to_sql(
            name="dim_date",
            con=conn,
            schema="dbo",
            if_exists="append",
            index=False,
            chunksize=200,
            method=None
        )

    print("Data insertion completed!")

    # ==================================================
    # 8. VALIDATE IMPORTED DATA
    # ==================================================

    with engine.connect() as conn:

        imported_count = conn.execute(
            text("SELECT COUNT(*) FROM dbo.dim_date")
        ).scalar()

        print("\nIMPORT VALIDATION")
        print("-" * 40)

        print("Expected rows:", len(dim_date))
        print("Imported rows:", imported_count)

        if imported_count == 942:
            print("\nDIM_DATE IMPORT SUCCESSFUL!")
        else:
            print("\nWARNING: Row count mismatch!")

except Exception as e:
    print("\nIMPORT FAILED!")
    print("Error:", str(e))
    raise

finally:
    engine.dispose()
