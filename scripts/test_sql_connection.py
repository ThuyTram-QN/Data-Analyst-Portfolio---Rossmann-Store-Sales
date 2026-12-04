
import pyodbc
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# SQL Server connection
connection_string = (
    "DRIVER={ODBC Driver 18 for SQL Server};"
    "SERVER=THUYTRAM\\SQLEXPRESS;"
    "DATABASE=rossmann_dw;"
    "Trusted_Connection=yes;"
    "TrustServerCertificate=yes;"
)

try:
    connection_url = URL.create(
        "mssql+pyodbc",
        query={"odbc_connect": connection_string}
    )

    engine = create_engine(connection_url)

    with engine.connect() as connection:
        result = connection.execute(
            text("SELECT @@SERVERNAME, DB_NAME()")
        ).fetchone()

        print("KET NOI THANH CONG!")
        print("Server:", result[0])
        print("Database:", result[1])

except Exception as error:
    print("KET NOI THAT BAI!")
    print(error)
