from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable
from pendulum import datetime
import pandas as pd
import os
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
import yfinance as yf

load_dotenv()

@dag(
    dag_id="usa_stocks_pipeline_v1",
    start_date=datetime(year=2026, month=1, day=1, tz="Asia/Kolkata"),
    schedule=CronDataIntervalTimetable("@daily", timezone="Asia/Kolkata"),
    catchup=True
)
def usa_stocks_pipeline():
    
    #Task 1
    @task.python
    def extract_data(**kwargs):
        import json
        
        print("Extracting data...")
        symbol_list = ['BAC', 'BERZ', 'BK', 'CM', 'DB', 'HDB', 'IBN', 'NBN', 'RY', 'SUUN']
        
        # Get the date for this DAG run
        date_interval_start = kwargs['data_interval_start'].in_timezone("Asia/Kolkata").date()
        date_interval_end = kwargs['data_interval_end'].in_timezone("Asia/Kolkata").date()
        print(f"Fetching data for date: {date_interval_start}")
        
        all_data = pd.DataFrame()

        for symbol in symbol_list:
            try:
                print(f"Fetching {symbol}...")
                
                # Create ticker object
                ticker = yf.Ticker(symbol)
                
                # Fetch data for the specific date (get a small range to ensure we have the date)
                
                print("date_interval_start",date_interval_start)
                print("date_interval_end",date_interval_end)

                df = ticker.history(start=date_interval_start, end=date_interval_end)
                
                if df.empty:
                    print(f"No data for {symbol} on {date_interval_start} (possibly weekend/holiday)")
                    continue
                
                # Reset index to make Date a column
                df = df.reset_index()
                
                # Convert date to date only (remove time)
                df['Trade_Date'] = pd.to_datetime(df['Date']).dt.date
                
                # Add symbol column
                df['Symbol'] = symbol
                
                # Select and reorder columns to match your schema
                df = df[['Symbol', 'Trade_Date', 'Open', 'High', 'Low', 'Close', 'Volume']]
                
                df.columns = df.columns.str.lower()

                all_data = pd.concat([all_data, df], ignore_index=True)
                print(f"✓ Successfully fetched {symbol}")
                
            except Exception as e:
                print(f"ERROR fetching {symbol}: {str(e)}")
                continue
        
        # Setup Database connection
        connection_string = f"postgresql://{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}"
        engine = create_engine(connection_string)

        print("Environment loaded and DB engine created.")

        # Store data into the 'usa_stocks_raw' table
        # all_data.to_sql('usa_stocks_raw', engine, if_exists='replace', index=False)

        if all_data.empty:
            print("No data found for the given date range.")
            return

        all_data_dict = all_data.to_dict(orient='records')

        with engine.connect() as conn:
            # Always wrap your SQL string in text()
            # 1. DELETE
            conn.execute(text("TRUNCATE TABLE usa_stocks_raw"))
            
            # 2. UPDATE
            conn.execute(text("""
                    INSERT INTO usa_stocks_raw
                    (symbol, trade_date, open, high, low, close, volume) 
                    VALUES
                    (:symbol, :trade_date, :open, :high, :low, :close, :volume)
                """), all_data_dict)
            
            # Commit is required for changes to save in modern SQLAlchemy
            conn.commit()

        print(all_data)
        print(f"Data stored in PostgreSQL successfully! ({len(all_data)} rows)")
        print(f"DEBUG: Connecting to database: {os.getenv('DB_NAME')}")

    @task.python
    def transform_data(**kwargs):
        print("Transforming data...")
        
        connection_string = f"postgresql://{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}"
        engine = create_engine(connection_string)

        #This timezone conversion is necessary as airflow stores the data in UTC and we want to use it in our local timezone 
        date_interval_start = kwargs['data_interval_start'].in_timezone("Asia/Kolkata").date()
        date_interval_end = kwargs['data_interval_end'].in_timezone("Asia/Kolkata").date()

        print('data_interval_start ',date_interval_start)
        print('data_interval_end ',date_interval_end)

        # params = {"date": "2026-02-06"}
        # params = {"date": date_interval_start}
        # df = pd.read_sql("SELECT * FROM usa_stocks_raw WHERE date = %(date)s", engine, params=params)
        df = pd.read_sql(f"SELECT * FROM usa_stocks_raw WHERE trade_date = '{date_interval_start}'", engine)

                
        # Check if query returned any rows
        if df.empty:
            print(f"No data for {date_interval_start} - skipping")
            return  # Exit early
        
        df[['open', 'high', 'low', 'close']] = df[['open', 'high', 'low', 'close']].astype(float)
        df['volume'] = df['volume'].astype(int)

        df = df[['symbol','trade_date', 'open', 'high', 'low', 'close', 'volume']]

        df_dict = df.to_dict(orient='records')

        # df.to_sql('usa_stocks_transformed', engine, if_exists='append', index=False)
        with engine.connect() as conn:
        # Always wrap your SQL string in text()

            conn.execute(text("""
                    INSERT INTO usa_stocks_transformed
                    (symbol, trade_date, open, high, low, close, volume) 
                    VALUES
                    (:symbol, :trade_date, :open, :high, :low, :close, :volume)
                """), df_dict)
        
            # Commit is required for changes to save in modern SQLAlchemy
            conn.commit()

        print("Data transformed and stored in PostgreSQL successfully!")


    @task.python
    def load_data():
        print("Loading data...")
        return "Data loaded"

    extract_data_task = extract_data()
    transform_data_task = transform_data()
    load_data_task = load_data()

    extract_data_task >> transform_data_task >> load_data_task

usa_stocks_pipeline()