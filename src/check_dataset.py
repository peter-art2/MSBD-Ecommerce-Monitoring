import pandas as pd
from pathlib import Path

folder = Path("data/raw")

for file in folder.glob("*.csv"):
    df = pd.read_csv(file)

    print("\n========================")
    print("FILE:", file.name)
    print("JUMLAH BARIS:", len(df))
    print("JUMLAH KOLOM:", len(df.columns))
    print("KOLOM:", list(df.columns))
    print("DATA KOSONG:", df.isnull().sum().sum())
    print("========================")