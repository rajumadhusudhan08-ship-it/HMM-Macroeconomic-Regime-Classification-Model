import os
import ssl
import pandas as pd
from sqlalchemy import create_engine,text
from sqlalchemy.orm import Session
from urllib.parse import quote_plus
from fredapi import Fred
from datetime import date
import matplotlib as plt

fred = Fred(api_key="YOUR_API_KEY")
ssl._create_default_https_context = ssl._create_unverified_context
password = quote_plus("MySQL PASSWORD")
engine = create_engine(f"mysql+pymysql://root:{password}@localhost:3306/sentinel")
DB_name = 'sentinel'

def ImportBulk():
    sdate = input("Enter start date of bulk import series in YYYY-MM-DD format: ")
    edate = input("Enter end date of bulk import series in YYYY-MM-DD format: ")
    additional_series = eval(input("Enter list of additional series to be imported: "))
    ext_series_data = {}


    series_config = {
        "daily": {
            "fred_freq":'d',
            "table":"fred_daily",
            "series_ids":["SOFR","EFFR","DGS10","DGS2","DGS30"]
        },
        "monthly": {
            "fred_freq":"m",
            "table":"fred_monthly",
            "series_ids": ["CPIAUCSL","UNRATE","PAYEMS","BOPGSTB"]
        },
        "quarterly":{
            "fred_freq":"q",
            "table":"fred_quarterly",
            "series_ids":["GDP"]
        }
    }
    if additional_series:
        for i in additional_series:
                frequency = input(f"Enter frequency code of {i} data series: ")
                if frequency == "d":
                    series_config["daily"]["series_ids"].append(i)
                elif frequency == "m":
                    series_config["monthly"]["series_ids"].append(i)
                elif frequency == "q":
                    series_config["quarterly"]["series_ids"].append(i)



    def SQLAppendBulk(df: pd.DataFrame,table_name: str):
        if df.empty:
            return

        clean_df = df.dropna(subset=["value"])

        records = clean_df.to_dict(orient="records")

        query = text(f"""
        INSERT INTO {table_name} (obs_date, series_id, value)
        VALUES (:obs_date, :series_id, :value)
        ON DUPLICATE KEY UPDATE value = VALUES(value)
        """)

        with engine.begin() as conn:
            conn.execute(query,records)

    for group_name, cfg in series_config.items():
        table_name = cfg["table"]
        freq = cfg["fred_freq"]
        all_dfs = []

        print(f"\n--- Processing {group_name.upper()} --> `{table_name}` ---")

        for s_id in cfg["series_ids"]:
            try:
                raw_series = fred.get_series(
                    s_id,
                    observation_start=sdate,
                    observation_end=edate,
                    frequency=freq
                )
                df = raw_series.reset_index()
                df.columns = ["obs_date","value"]
                df["obs_date"]=pd.to_datetime(df["obs_date"]).dt.date
                df["series_id"]=s_id
                all_dfs.append(df[["obs_date","series_id","value"]])
                print(f"Fetched {s_id}: {len(df)} rows")

            except Exception as e:
                print(f"[ERROR] failed to fetch {s_id}:{e}")

        if all_dfs:
            combined_df = pd.concat(all_dfs,ignore_index=True)
            SQLAppendBulk(combined_df,table_name)
            print(f"Successfully upserted {len(combined_df)} total rows into `{table_name}`")



def UpdateDB():
    f = input("What frequency code would you like to update? ")
    freq_map = {
        "d": ["daily"],
        "daily": ["daily"],
        "m": ["monthly"],
        "monthly": ["monthly"],
        "q": ["quarterly"],
        "quarterly": ["quarterly"],
        "all": ["daily", "monthly", "quarterly"]
    }
    selected_groups = freq_map[f]

    series_config = {
            "daily": {
                "fred_freq":'d',
                "table":"fred_daily",
                "series_ids":["SOFR","EFFR","DGS10","DGS2","DGS30"]
            },
            "monthly": {
                "fred_freq":"m",
                "table":"fred_monthly",
                "series_ids": ["CPIAUCSL","UNRATE","PAYEMS","BOPGSTB"]
            },
            "quarterly":{
                "fred_freq":"q",
                "table":"fred_quarterly",
                "series_ids":["GDP"]
            }
        }

    
    def SQLAppendUpdate(df: pd.DataFrame,table_name: str):
        if df.empty:
            return

        clean_df = df.dropna(subset=["value"])

        records = clean_df.to_dict(orient="records")

        query = text(f"""
        INSERT INTO {table_name} (obs_date, series_id, value)
        VALUES (:obs_date, :series_id, :value)
        ON DUPLICATE KEY UPDATE value = VALUES(value)
        """)

        with engine.begin() as conn:
            conn.execute(query,records)

    for group_name in selected_groups:
            cfg = series_config[group_name]
            table_name = cfg["table"]
            freq = cfg["fred_freq"]
            all_dfs = []
    
            print(f"\n--- Processing {group_name.upper()} --> `{table_name}` ---")
    
            for s_id in cfg["series_ids"]:
                try:
                    raw_series = fred.get_series(
                        s_id,
                        sort_order = "desc",
                        limit = 1
                    ).dropna()
                    if raw_series.empty:
                        continue
                    latest_fred_date = pd.to_datetime(raw_series.index[-1]).date()
                    latest_fred_val = float(raw_series.iloc[-1])
                    last_row_query = text(f"""SELECT obs_date, value
                    FROM {table_name}
                    WHERE series_id = :s_id
                    ORDER BY obs_date DESC
                    LIMIT 1
                    """)
                    last_db = pd.read_sql(last_row_query, con=engine, params={"s_id": s_id})

                    if not last_db.empty:
                        db_date = pd.to_datetime(last_db["obs_date"].iloc[-1]).date()
                        db_val = float(last_db["value"].iloc[-1])

                        if latest_fred_date == db_date and round(latest_fred_val, 6) == round(db_val, 6):
                            print(f"  {s_id}: already updated ({db_date} -> {db_val})")
                            continue
                    all_dfs.append(pd.DataFrame([{
                        "obs_date": latest_fred_date,
                        "series_id": s_id,
                        "value": latest_fred_val}]))
                    print(f"  {s_id}: new/revised data found ({latest_fred_date} -> {latest_fred_val})")

                except Exception as e:
                    print(f"[ERROR] Failed to check/fetch {s_id}: {e}")

                    df = raw_series.reset_index()
                    df.columns = ["obs_date","value"]
                    df["obs_date"]=pd.to_datetime(df["obs_date"]).dt.date
                    df["series_id"]=s_id
                    all_dfs.append(df[["obs_date","series_id","value"]])
                    print(f"Fetched {s_id}: {len(df)} rows")
    
    
    if all_dfs:
        combined_df = pd.concat(all_dfs,ignore_index=True)
        SQLAppendUpdate(combined_df,table_name)
        print(f"Successfully upserted {len(combined_df)} total rows into `{table_name}`")

def GDPGrowthComp():
    session = Session(engine)
    d1 = pd.DataFrame(session.execute(text("select * from fred_quarterly;")))
    d1["annualized_qoq"]=(((1 + d1["value"].pct_change()) ** 4) - 1)*100
    d1["qoq_pct"] = d1["value"].pct_change()*100
    clean_d1 = d1.astype(object).where(pd.notnull(d1), None)
    records = clean_d1.to_dict(orient="records")
    query = text("""
        INSERT INTO fred_quarterly (obs_date, series_id, value, annualized_qoq,qoq_pct)
        VALUES (:obs_date, :series_id, :value, :annualized_qoq, :qoq_pct)
        ON DUPLICATE KEY UPDATE
            value = VALUES(value),
            annualized_qoq = VALUES(annualized_qoq),
            qoq_pct = VALUES(qoq_pct)
    """)
    with engine.begin() as conn:
        conn.execute(query,records)

