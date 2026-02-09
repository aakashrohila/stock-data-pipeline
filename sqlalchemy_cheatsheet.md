# SQLAlchemy & Pandas Cheatsheet

Since you are already using `create_engine` with Pandas, you've handled the hardest part. Here is how to perform common operations.

## 1. Connection Recap
```python
from sqlalchemy import create_engine, text
import pandas as pd

# Your engine (from previously discussed .env setup)
url = f"postgresql://{user}:{password}@{host}:{port}/{db_name}"
engine = create_engine(url)
```

## 2. Writing Data (Pandas)
| Action | Command |
| :--- | :--- |
| **New Table** | `df.to_sql('table_name', engine)` |
| **Append** | `df.to_sql('table_name', engine, if_exists='append')` |
| **Replace** | `df.to_sql('table_name', engine, if_exists='replace')` |
| **No Index** | `df.to_sql('table_name', engine, index=False)` |

## 3. Fetching Data (Pandas)
The easiest way to get data back into a Dataframe.

```python
from sqlalchemy import text

# A. Get the whole table
df = pd.read_sql("usa_stocks", engine)

# B. Get data using a Custom SQL Query
df = pd.read_sql(text("SELECT * FROM usa_stocks WHERE close > 200"), engine)

# C. Using Parameters (Prevents SQL Injection)
# Note: You MUST wrap the query in text() to use the :name syntax
params = {"price": 150}
df = pd.read_sql(text("SELECT * FROM usa_stocks WHERE close > :price"), engine, params=params)
```

## 4. Basic SQL Operations (Raw SQLAlchemy)
If you need to run a command that *doesn't* return a table (like deleting or updating), use `engine.connect()`.

```python
with engine.connect() as conn:
    # Always wrap your SQL string in text()
    # 1. DELETE
    conn.execute(text("DELETE FROM usa_stocks WHERE volume < 100"))
    
    # 2. UPDATE
    conn.execute(text("UPDATE usa_stocks SET symbol = 'IBM-OLD' WHERE date < '2024-01-01'"))
    
    # 3. DROP Table
    conn.execute(text("DROP TABLE IF EXISTS old_data"))
    
    # Commit is required for changes to save in modern SQLAlchemy
    conn.commit()
```

## 5. Checking Data Info
Quick ways to inspect your database without a GUI.

```python
from sqlalchemy import inspect

inspector = inspect(engine)

# List all tables
print(inspector.get_table_names())

# Get column names and types for a specific table
columns = inspector.get_columns('usa_stocks')
for col in columns:
    print(f"Column: {col['name']} | Type: {col['type']}")
```

## Pro Tip: Automatic Table Creation
When using `to_sql`, Pandas chooses the column types for you. If a column is weird in the database, check your Pandas data types (`df.dtypes`) before saving!
