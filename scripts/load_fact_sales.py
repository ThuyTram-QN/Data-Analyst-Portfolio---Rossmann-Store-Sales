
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
        f"Cannot find file: {FACT_FILE}"
    )

# ==================================================
# 2. CONFIGURATION
# ==================================================
EXPECTED_ROWS = 1_017_209
READ_CHUNK_SIZE = 10_000
INSERT_CHUNK_SIZE = 5_000

SOURCE_COLUMNS = [
    "Store",
    "Date",
    "Sales",
    "Customers",
    "SalesPerCustomer",
    "Open",
    "Is_Zero_Sales_Open",
    "Promo",
    "Is_Promo2_Active",
    "CompetitionOpenMonths",
    "StateHoliday",
    "StateHolidayLabel",
    "SchoolHoliday"
]

COLUMN_MAPPING = {
    "Store": "store_id",
    "Date": "date_id",
    "Sales": "sales",
    "Customers": "customers",
    "SalesPerCustomer": "sales_per_customer",
    "Open": "open",
    "Is_Zero_Sales_Open": "is_zero_sales_open",
    "Promo": "promo",
    "Is_Promo2_Active": "is_promo2_active",
    "CompetitionOpenMonths": "competition_open_months",
    "StateHoliday": "state_holiday",
    "StateHolidayLabel": "state_holiday_label",
    "SchoolHoliday": "school_holiday"
}

TARGET_COLUMNS = [
    "store_id",
    "date_id",
    "sales",
    "customers",
    "sales_per_customer",
    "open",
    "is_zero_sales_open",
    "promo",
    "is_promo2_active",
    "competition_open_months",
    "state_holiday",
    "state_holiday_label",
    "school_holiday"
]

# Rossmann StateHoliday mapping
HOLIDAY_MAPPING = {
    "0": "No Holiday",
    "a": "Public Holiday",
    "b": "Easter Holiday",
    "c": "Christmas"
}

# ==================================================
# 3. SQL SERVER CONNECTION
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
# 4. DATA TRANSFORMATION
# ==================================================
def transform_chunk(df):

    # ----------------------------------------------
    # Rename and select columns
    # ----------------------------------------------
    df = df.rename(columns=COLUMN_MAPPING)
    df = df[TARGET_COLUMNS].copy()

    # ----------------------------------------------
    # Convert Date
    # ----------------------------------------------
    df["date_id"] = pd.to_datetime(
        df["date_id"],
        errors="coerce"
    )

    if df["date_id"].isna().any():
        raise ValueError("Invalid or NULL date_id!")

    df["date_id"] = df["date_id"].dt.date

    # ----------------------------------------------
    # Convert required integer columns
    # ----------------------------------------------
    required_integer_columns = [
        "store_id",
        "sales",
        "customers",
        "open",
        "is_zero_sales_open",
        "promo",
        "is_promo2_active",
        "school_holiday"
    ]

    for col in required_integer_columns:

        values = pd.to_numeric(
            df[col],
            errors="coerce"
        )

        if values.isna().any():
            raise ValueError(
                f"{col} contains NULL or invalid values!"
            )

        if not (values % 1 == 0).all():
            raise ValueError(
                f"{col} contains non-integer values!"
            )

        df[col] = values.astype("int64")

    # ----------------------------------------------
    # Convert nullable integer column
    # ----------------------------------------------
    col = "competition_open_months"

    values = pd.to_numeric(
        df[col],
        errors="coerce"
    )

    if (values.dropna() % 1 != 0).any():
        raise ValueError(
            f"{col} contains non-integer values!"
        )

    df[col] = values.map(
        lambda x: int(x) if pd.notna(x) else None
    )

    # ----------------------------------------------
    # Convert SalesPerCustomer
    # ----------------------------------------------
    values = pd.to_numeric(
        df["sales_per_customer"],
        errors="coerce"
    )

    df["sales_per_customer"] = values.map(
        lambda x: float(x) if pd.notna(x) else None
    )

    # ----------------------------------------------
    # Normalize StateHoliday
    # ----------------------------------------------
    df["state_holiday"] = (
        df["state_holiday"]
        .astype("string")
        .str.strip()
        .str.lower()
        .replace({
            "0.0": "0"
        })
    )

    if df["state_holiday"].isna().any():
        raise ValueError(
            "state_holiday contains NULL values!"
        )

    unknown_codes = (
        set(df["state_holiday"].unique())
        - set(HOLIDAY_MAPPING.keys())
    )

    if unknown_codes:
        raise ValueError(
            f"Unknown StateHoliday codes: {unknown_codes}"
        )

    # ----------------------------------------------
    # Repair StateHolidayLabel
    # ----------------------------------------------
    df["state_holiday_label"] = (
        df["state_holiday_label"]
        .astype("string")
        .str.strip()
    )

    # Identify missing labels
    missing_labels = (
        df["state_holiday_label"].isna()
        | (df["state_holiday_label"] == "")
    )

    # Reconstruct labels using StateHoliday
    expected_labels = df["state_holiday"].map(
        HOLIDAY_MAPPING
    )

    repaired_count = int(missing_labels.sum())

    df.loc[
        missing_labels,
        "state_holiday_label"
    ] = expected_labels[missing_labels]

    # Validate after repair
    if df["state_holiday_label"].isna().any():
        raise ValueError(
            "Unable to repair StateHolidayLabel!"
        )

    df["state_holiday"] = (
        df["state_holiday"].astype(str)
    )

    df["state_holiday_label"] = (
        df["state_holiday_label"].astype(str)
    )

    # Check SQL VARCHAR limits
    if df["state_holiday"].str.len().max() > 10:
        raise ValueError(
            "state_holiday exceeds VARCHAR(10)!"
        )

    if df["state_holiday_label"].str.len().max() > 20:
        raise ValueError(
            "state_holiday_label exceeds VARCHAR(20)!"
        )

    # ----------------------------------------------
    # Check primary key in current batch
    # ----------------------------------------------
    if df.duplicated(
        subset=["store_id", "date_id"]
    ).any():
        raise ValueError(
            "Duplicate (store_id, date_id) detected!"
        )

    return df, repaired_count


# ==================================================
# 5. LOAD DATA INTO SQL SERVER
# ==================================================
print("=" * 60)
print("LOADING FACT_SALES")
print("=" * 60)

# Check source columns
source_header = pd.read_csv(
    FACT_FILE,
    nrows=0
)

missing_columns = (
    set(SOURCE_COLUMNS) - set(source_header.columns)
)

if missing_columns:
    raise ValueError(
        f"Missing source columns: {missing_columns}"
    )

total_loaded = 0
total_repaired_labels = 0

try:

    with engine.begin() as conn:

        # ------------------------------------------
        # Check target table
        # ------------------------------------------
        existing_count = conn.execute(
            text("SELECT COUNT(*) FROM dbo.fact_sales")
        ).scalar()

        if existing_count > 0:
            raise RuntimeError(
                f"dbo.fact_sales already contains "
                f"{existing_count:,} rows. "
                "Loading stopped to prevent duplicates."
            )

        # ------------------------------------------
        # Validate dimension tables
        # ------------------------------------------
        store_count = conn.execute(
            text("SELECT COUNT(*) FROM dbo.dim_store")
        ).scalar()

        date_count = conn.execute(
            text("SELECT COUNT(*) FROM dbo.dim_date")
        ).scalar()

        if store_count != 1115:
            raise ValueError(
                f"Expected 1115 stores, found {store_count}"
            )

        if date_count != 942:
            raise ValueError(
                f"Expected 942 dates, found {date_count}"
            )

        print("\nDimension tables validated.")
        print("Stores:", store_count)
        print("Dates:", date_count)

        # ------------------------------------------
        # Read CSV in batches
        # ------------------------------------------
        reader = pd.read_csv(
            FACT_FILE,
            usecols=SOURCE_COLUMNS,
            chunksize=READ_CHUNK_SIZE
        )

        print("\nStarting batch import...")

        for batch_number, chunk in enumerate(
            reader,
            start=1
        ):

            fact_sales, repaired_count = (
                transform_chunk(chunk)
            )

            # Insert current batch
            fact_sales.to_sql(
                name="fact_sales",
                con=conn,
                schema="dbo",
                if_exists="append",
                index=False,
                chunksize=INSERT_CHUNK_SIZE,
                method=None
            )

            total_loaded += len(fact_sales)
            total_repaired_labels += repaired_count

            print(
                f"Batch {batch_number}: "
                f"{len(fact_sales):,} rows | "
                f"Total: {total_loaded:,} | "
                f"Labels repaired: {repaired_count:,}"
            )

        # ------------------------------------------
        # Validate source row count
        # ------------------------------------------
        if total_loaded != EXPECTED_ROWS:
            raise ValueError(
                f"Expected {EXPECTED_ROWS:,} rows, "
                f"processed {total_loaded:,} rows!"
            )

    # ==================================================
    # 6. VALIDATE IMPORTED DATA
    # ==================================================
    print("\nIMPORT VALIDATION")
    print("-" * 45)

    with engine.connect() as conn:

        imported_count = conn.execute(
            text(
                "SELECT COUNT(*) FROM dbo.fact_sales"
            )
        ).scalar()

        duplicate_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM (
                    SELECT store_id, date_id
                    FROM dbo.fact_sales
                    GROUP BY store_id, date_id
                    HAVING COUNT(*) > 1
                ) AS duplicates
            """)
        ).scalar()

        unmatched_stores = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM dbo.fact_sales f
                LEFT JOIN dbo.dim_store s
                    ON f.store_id = s.store_id
                WHERE s.store_id IS NULL
            """)
        ).scalar()

        unmatched_dates = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM dbo.fact_sales f
                LEFT JOIN dbo.dim_date d
                    ON f.date_id = d.date_id
                WHERE d.date_id IS NULL
            """)
        ).scalar()

    print("Expected rows:", f"{EXPECTED_ROWS:,}")
    print("Processed rows:", f"{total_loaded:,}")
    print("Imported rows:", f"{imported_count:,}")
    print("Repaired holiday labels:", f"{total_repaired_labels:,}")
    print("Duplicate keys:", duplicate_count)
    print("Unmatched stores:", unmatched_stores)
    print("Unmatched dates:", unmatched_dates)

    if (
        imported_count == EXPECTED_ROWS
        and duplicate_count == 0
        and unmatched_stores == 0
        and unmatched_dates == 0
    ):
        print("\nFACT_SALES IMPORT SUCCESSFUL!")
    else:
        print("\nWARNING: Please investigate validation results.")

except Exception as e:

    print("\nIMPORT FAILED!")
    print("Error:", str(e))
    print(
        "If the error occurred during insertion, "
        "the transaction should have been rolled back."
    )
    raise

finally:
    engine.dispose()
