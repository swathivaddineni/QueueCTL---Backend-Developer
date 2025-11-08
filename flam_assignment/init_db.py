import sqlite3

# Connect to the database (creates it if it doesn't exist)
conn = sqlite3.connect("storage.db")
cur = conn.cursor()

# Drop old jobs table if any
cur.execute("DROP TABLE IF EXISTS jobs")

# Create the updated jobs table
cur.execute("""
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    command TEXT,
    state TEXT,
    result TEXT,
    attempts INTEGER DEFAULT 0,
    max_retries INTEGER DEFAULT 3,
    created_at TEXT,
    updated_at TEXT,
    last_error TEXT
)
""")

conn.commit()
conn.close()

print("✅ storage.db initialized successfully with updated 'jobs' table (includes result column).")
