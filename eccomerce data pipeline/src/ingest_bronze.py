import os
import pandas as pd
from sqlalchemy import create_engine

DATABASE_URL = "postgresql://postgres:postgrespassword@localhost:5432/medallion_db"
engine = create_engine(DATABASE_URL)

raw_data_dir = os.path.join("data", "raw")

for filename in os.listdir(raw_data_dir):
    if filename.endswith(".csv"):
        file_path = os.path.join(raw_data_dir, filename)
        table_name = "raw_" + filename.replace("olist_", "").replace("_dataset.csv", "").replace(".csv", "")
        print(f"Incarcam fisieul {filename} in schema bronze.{table_name}")
        df = pd.read_csv(file_path)

        df.to_sql(
            name = table_name,
            con = engine,
            schema = "bronze",
            if_exists = "replace",
            index = False
        )