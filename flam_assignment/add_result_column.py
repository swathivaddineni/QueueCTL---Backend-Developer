import sqlite3

db_path = "storage.db"

conn = sqlite3.connect(db_path)
cur = conn.cursor()

try:
    cur.execute("ALTER TABLE jobs ADD COLUMN result TEXT;")
    conn.commit()
    print("✅ Added 'result' column successfully.")
except sqlite3.OperationalError as e:
    if "duplicate column name" in str(e):
        print("ℹ️ 'result' column already exists.")
    else:
        print("⚠️ Error:", e)

conn.close()
