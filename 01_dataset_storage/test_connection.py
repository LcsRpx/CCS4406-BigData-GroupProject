from pymongo import MongoClient
from urllib.parse import quote_plus

username = input("Enter database username: ")
password = quote_plus(input("Enter database password: "))

uri = f"mongodb+srv://{username}:{password}@ccs4406cluster.p3nmyyz.mongodb.net/"

client = MongoClient(uri, serverSelectionTimeoutMS=10000)

try:
    client.admin.command("ping")
    print("MongoDB Atlas connected successfully!")
except Exception as e:
    print("Connection failed:", e)
finally:
    client.close()