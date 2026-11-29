import csv, random, datetime
random.seed(42)
cities = ["Delhi","Mumbai","Chennai","Kolkata","Bengaluru","Pune","Hyderabad","Jaipur"]
cats   = ["grocery","fuel","electronics","travel","food","recharge"]
rows = []
start = datetime.datetime(2026, 11, 1, 0, 0, 0)
for i in range(1, 1201):
    rows.append({
        "txn_id": f"T{i:06d}",
        "user_id": f"U{random.randint(1000,1999)}",
        "amount": round(random.uniform(50, 25000), 2),
        "city": random.choice(cities),
        "category": random.choice(cats),
        "txn_time": (start + datetime.timedelta(minutes=i)).strftime("%Y-%m-%d %H:%M:%S")
    })
with open("input_data.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
    w.writeheader()
    w.writerows(rows)
print("rows written:", len(rows))
