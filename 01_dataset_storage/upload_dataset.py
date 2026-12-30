import pandas as pd
from pymongo import MongoClient
from urllib.parse import quote_plus
from getpass import getpass

username = input("Enter database username: ")
password = quote_plus(getpass("Enter database password: "))

uri = f"mongodb+srv://{username}:{password}@ccs4406cluster.p3nmyyz.mongodb.net/"

client = MongoClient(uri)

try:
    client.admin.command("ping")
    print("Connected successfully!")

    # Create database and collection
    db = client["ccs4406_bigdata"]
    collection = db["raw_transactions"]

    # Read dataset
    df = pd.read_csv("01_dataset_storage/online_retail_II.csv")

    # Replace missing values with None
    df = df.astype(object).where(pd.notnull(df), None)

    # Convert rows into MongoDB documents
    records = df.to_dict("records")

    # Upload in batches of 10,000
    batch_size = 10000

    for i in range(0, len(records), batch_size):
        batch = records[i:i + batch_size]
        collection.insert_many(batch)
        print(f"Uploaded {min(i + batch_size, len(records))} records")

    print("Upload completed!")
    print("Total stored records:", collection.count_documents({}))

finally:
    client.close()
