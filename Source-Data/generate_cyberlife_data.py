#!/usr/bin/env python3
"""
Generate a synthetic CyberLife retail star-schema dataset.

Outputs:
  DimStore.csv, DimProduct.csv, DimCustomer.csv, FactSales.csv

Install:
  pip install numpy pandas faker pyarrow

Example:
  python generate_cyberlife_data.py --output-dir ./data --sales-rows 1000000 --seed 42
  python generate_cyberlife_data.py --output-dir ./data --sales-rows 1000000 --format parquet

Notes:
- The 48 contiguous US states are used; Alaska, Hawaii, and territories are excluded.
- Coordinates are generated near a curated set of mainland US city anchors. In the
  profiling notebook, reverse_geocoder can infer an approximate nearest city/state
  without a paid API or live geocoding service.
- Customer birth dates intentionally use mixed formats and include a small number
  of invalid/malformed values for data-quality exercises. All valid generated
  birth dates are for adults aged 18 through 79 on the generation date.
"""
from __future__ import annotations

import argparse
import os
import random
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

# Approximate city anchors: (city, state, latitude, longitude).
# Coordinates jitter around these anchors, remaining within the contiguous US.
CITY_ANCHORS = [
    ("New York", "NY", 40.7128, -74.0060), ("Buffalo", "NY", 42.8864, -78.8784),
    ("Los Angeles", "CA", 34.0522, -118.2437), ("San Francisco", "CA", 37.7749, -122.4194),
    ("San Diego", "CA", 32.7157, -117.1611), ("Sacramento", "CA", 38.5816, -121.4944),
    ("Chicago", "IL", 41.8781, -87.6298), ("Springfield", "IL", 39.7817, -89.6501),
    ("Houston", "TX", 29.7604, -95.3698), ("Dallas", "TX", 32.7767, -96.7970),
    ("Austin", "TX", 30.2672, -97.7431), ("San Antonio", "TX", 29.4241, -98.4936),
    ("Phoenix", "AZ", 33.4484, -112.0740), ("Tucson", "AZ", 32.2226, -110.9747),
    ("Philadelphia", "PA", 39.9526, -75.1652), ("Pittsburgh", "PA", 40.4406, -79.9959),
    ("Miami", "FL", 25.7617, -80.1918), ("Orlando", "FL", 28.5383, -81.3792),
    ("Tampa", "FL", 27.9506, -82.4572), ("Jacksonville", "FL", 30.3322, -81.6557),
    ("Seattle", "WA", 47.6062, -122.3321), ("Spokane", "WA", 47.6588, -117.4260),
    ("Denver", "CO", 39.7392, -104.9903), ("Colorado Springs", "CO", 38.8339, -104.8214),
    ("Boston", "MA", 42.3601, -71.0589), ("Worcester", "MA", 42.2626, -71.8023),
    ("Atlanta", "GA", 33.7490, -84.3880), ("Savannah", "GA", 32.0809, -81.0912),
    ("Detroit", "MI", 42.3314, -83.0458), ("Grand Rapids", "MI", 42.9634, -85.6681),
    ("Minneapolis", "MN", 44.9778, -93.2650), ("Kansas City", "MO", 39.0997, -94.5786),
    ("St Louis", "MO", 38.6270, -90.1994), ("Nashville", "TN", 36.1627, -86.7816),
    ("Memphis", "TN", 35.1495, -90.0490), ("Charlotte", "NC", 35.2271, -80.8431),
    ("Raleigh", "NC", 35.7796, -78.6382), ("Columbus", "OH", 39.9612, -82.9988),
    ("Cleveland", "OH", 41.4993, -81.6944), ("Portland", "OR", 45.5152, -122.6784),
    ("Las Vegas", "NV", 36.1699, -115.1398), ("Salt Lake City", "UT", 40.7608, -111.8910),
    ("New Orleans", "LA", 29.9511, -90.0715), ("Oklahoma City", "OK", 35.4676, -97.5164),
    ("Little Rock", "AR", 34.7465, -92.2896), ("Des Moines", "IA", 41.5868, -93.6250),
    ("Omaha", "NE", 41.2565, -95.9345), ("Boise", "ID", 43.6150, -116.2023),
    ("Milwaukee", "WI", 43.0389, -87.9065), ("Charleston", "SC", 32.7765, -79.9311),
    ("Richmond", "VA", 37.5407, -77.4360), ("Baltimore", "MD", 39.2904, -76.6122),
    ("Newark", "NJ", 40.7357, -74.1724), ("Manchester", "NH", 42.9956, -71.4548),
    ("Providence", "RI", 41.8240, -71.4128), ("Burlington", "VT", 44.4759, -73.2121),
    ("Portland", "ME", 43.6591, -70.2568), ("Wilmington", "DE", 39.7447, -75.5484),
    ("Huntington", "WV", 38.4192, -82.4452), ("Fargo", "ND", 46.8772, -96.7898),
    ("Sioux Falls", "SD", 43.5446, -96.7311), ("Billings", "MT", 45.7833, -108.5007),
    ("Cheyenne", "WY", 41.1400, -104.8202), ("Albuquerque", "NM", 35.0844, -106.6504),
    ("Birmingham", "AL", 33.5186, -86.8104), ("Jackson", "MS", 32.2988, -90.1848),
    ("Louisville", "KY", 38.2527, -85.7585), ("Indianapolis", "IN", 39.7684, -86.1581),
    ("Charleston", "WV", 38.3498, -81.6326),
]
STATES = sorted({x[1] for x in CITY_ANCHORS})
# Ensure all 48 contiguous states have at least one store; state coordinates are
# approximate central anchors used only for store placement.
STATE_CENTERS = {
"AL":(32.8067,-86.7911),"AZ":(34.2744,-111.6602),"AR":(34.8938,-92.4426),
"CA":(36.7783,-119.4179),"CO":(39.5501,-105.7821),"CT":(41.6032,-73.0877),
"DE":(38.9108,-75.5277),"FL":(27.6648,-81.5158),"GA":(32.1656,-82.9001),
"ID":(44.0682,-114.742),"IL":(40.6331,-89.3985),"IN":(40.2672,-86.1349),
"IA":(41.878,-93.0977),"KS":(39.0119,-98.4842),"KY":(37.8393,-84.270),
"LA":(30.9843,-91.9623),"ME":(45.2538,-69.4455),"MD":(39.0458,-76.6413),
"MA":(42.4072,-71.3824),"MI":(44.3148,-85.6024),"MN":(46.7296,-94.6859),
"MS":(32.3547,-89.3985),"MO":(37.9643,-91.8318),"MT":(46.8797,-110.3626),
"NE":(41.4925,-99.9018),"NV":(38.8026,-116.4194),"NH":(43.1939,-71.5724),
"NJ":(40.0583,-74.4057),"NM":(34.5199,-105.8701),"NY":(43.2994,-74.2179),
"NC":(35.7596,-79.0193),"ND":(47.5515,-101.002),"OH":(40.4173,-82.9071),
"OK":(35.0078,-97.0929),"OR":(43.8041,-120.5542),"PA":(41.2033,-77.1945),
"RI":(41.5801,-71.4774),"SC":(33.8361,-81.1637),"SD":(43.9695,-99.9018),
"TN":(35.5175,-86.5804),"TX":(31.9686,-99.9018),"UT":(39.321,-111.0937),
"VT":(44.5588,-72.5778),"VA":(37.4316,-78.6569),"WA":(47.7511,-120.7401),
"WV":(38.5976,-80.4549),"WI":(44.5,-89.5),"WY":(43.076,-107.2903)
}
PREFIXES = {
    "AP": ("Personal Assistant", "Companion and personal assistance androids", 45000, 85000),
    "RK": ("Law Enforcement & Military", "Investigation, policing, and tactical androids", 90000, 180000),
    "JS": ("Industrial", "Industrial, logistics, and heavy-work androids", 55000, 110000),
    "AX": ("Domestic Maintenance", "Housekeeping, cleaning, and home-maintenance androids", 25000, 55000),
    "PR": ("Caregiving", "Healthcare support and elder-care androids", 35000, 75000),
    "WR": ("Hospitality", "Retail, reception, and hospitality androids", 30000, 65000),
    "HM": ("Agriculture", "Agricultural and outdoor maintenance androids", 40000, 90000),
}
FIRST_NAMES = ["Connor","Kara","Markus","Alice","Luther","North","Simon","Josh","Hank","Chloe",
               "Eden","Daniel","Ralph","Gavin","Amanda","Carl","Rose","Zlatko","Elijah","Maya"]
LAST_NAMES = ["Anderson","Stern","Manfred","Williams","Reed","Chen","Patel","Johnson","Smith",
              "Garcia","Brown","Davis","Miller","Wilson","Moore","Taylor","Thomas","Jackson"]
SPECIALS = ["'", "-", ".", " ", "!", "@", "#", "é", "ü", "ñ", "’"]

def messy_name(name, rng):
    if rng.random() < 0.10:
        pos = rng.randrange(len(name))
        name = name[:pos] + rng.choice(SPECIALS) + name[pos:]
    if rng.random() < 0.04:
        name = name.upper()
    if rng.random() < 0.03:
        name = name.lower()
    return name

def birthdate_value(rng, today):
    age = rng.randint(18, 79)
    start = date(today.year-age, 1, 1)
    end = date(today.year-age, 12, 31)
    d = start + timedelta(days=rng.randint(0, (end-start).days))
    fmt = rng.choices(
        ["%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y", "%b %d, %Y", "%Y/%m/%d",
         "%m-%d-%y", "%d/%m/%Y", "%Y.%m.%d"],
        weights=[35,20,10,8,8,7,7,5], k=1
    )[0]
    value = d.strftime(fmt)
    # Deliberate small malformed tail to create parsing exceptions for profiling.
    if rng.random() < 0.012:
        value = rng.choice(["unknown", "13/40/1980", "31/02/1975", "", "199X-04-12"])
    return value

def make_products(n=140, seed=42):
    rng = random.Random(seed)
    rows=[]
    prefixes=list(PREFIXES)
    for i in range(1,n+1):
        prefix=rng.choice(prefixes)
        category, desc, low, high=PREFIXES[prefix]
        sku=f"{prefix}-{i:03d}"
        rows.append({
            "ProductKey":i, "ProductSKU":sku, "ProductName":f"CyberLife {prefix} Series {i:03d}",
            "Prefix":prefix, "Category":category, "ProductDescription":desc,
            "ListPrice":round(rng.uniform(low,high),2), "LaunchDate":date(2036,1,1)+timedelta(days=rng.randint(0,3650)),
            "IsActive":rng.choices([True,False],[0.92,0.08])[0]
        })
    return pd.DataFrame(rows)

def make_stores(seed=42):
    rng=random.Random(seed+1)
    rows=[]; key=1
    for state,(lat,lon) in STATE_CENTERS.items():
        for j in range(rng.randint(1,5)):
            rows.append({"StoreKey":key,"StoreID":f"CL-{state}-{j+1:02d}",
                "StoreName":f"CyberLife {state} {j+1}","StateCode":state,
                "Latitude":round(lat+rng.uniform(-0.8,0.8),5),
                "Longitude":round(lon+rng.uniform(-0.8,0.8),5),
                "StoreType":rng.choice(["Retail","Experience Center","Business Sales"]),
                "OpenDate":date(2036,1,1)+timedelta(days=rng.randint(0,2500))})
            key+=1
    return pd.DataFrame(rows)

def make_customers(n, seed=42, today=None):
    rng=random.Random(seed+2); fake=Faker("en_US"); today=today or date.today()
    rows=[]
    for i in range(1,n+1):
        anchor=rng.choice(CITY_ANCHORS)
        city,state,lat,lon=anchor
        # Jitter within a modest metro radius; reverse geocoding is approximate.
        clat=max(24.5,min(49.3,lat+rng.uniform(-0.18,0.18)))
        clon=max(-124.7,min(-66.9,lon+rng.uniform(-0.22,0.22)))
        rows.append({
            "CustomerKey":i,"CustomerID":f"CUST-{i:07d}",
            "FirstName":messy_name(rng.choice(FIRST_NAMES),rng),
            "LastName":messy_name(rng.choice(LAST_NAMES),rng),
            "Email":fake.email() if rng.random()>.025 else fake.email().replace("@",""),
            "Phone":fake.phone_number(),
            "BirthDate":birthdate_value(rng,today),
            "AddressID":f"customer_{i}-address_{rng.randint(1,3)}",
            "AddressLine1":fake.street_address(),
            "AddressLine2":fake.secondary_address() if rng.random()<.25 else "",
            "PostalCode":fake.postcode(),
            "Latitude":round(clat,6),"Longitude":round(clon,6),
            "CustomerType":rng.choices(["Residential","Business"],[0.82,0.18])[0],
            "CreatedDate":today-timedelta(days=rng.randint(0,2500))
        })
    return pd.DataFrame(rows)

def write_frame(df, path, fmt):
    if fmt=="parquet": df.to_parquet(path,index=False)
    else: df.to_csv(path,index=False)

def generate_sales(path, n, customers, products, stores, seed, fmt, chunk_size):
    rng=np.random.default_rng(seed+3)
    py_rng=random.Random(seed+3)
    cust_keys=customers["CustomerKey"].to_numpy()
    prod_keys=products["ProductKey"].to_numpy()
    store_keys=stores["StoreKey"].to_numpy()
    product_price=products.set_index("ProductKey")["ListPrice"].to_dict()
    product_sku=products.set_index("ProductKey")["ProductSKU"].to_dict()
    store_state=stores.set_index("StoreKey")["StateCode"].to_dict()
    start=date(2038,1,1); end=date(2040,12,31)
    days=(end-start).days
    mode="w"
    for offset in range(0,n,chunk_size):
        size=min(chunk_size,n-offset)
        ck=rng.choice(cust_keys,size=size)
        pk=rng.choice(prod_keys,size=size)
        sk=rng.choice(store_keys,size=size)
        qty=rng.choice([1,2,3],size=size,p=[.91,.08,.01])
        dates=[start+timedelta(days=int(x)) for x in rng.integers(0,days+1,size=size)]
        unit=np.array([product_price[int(x)] for x in pk])
        discount=rng.choice([0,.03,.05,.10,.15],size=size,p=[.55,.15,.15,.10,.05])
        gross=unit*qty
        total=np.round(gross*(1-discount),2)
        df=pd.DataFrame({
            "SalesKey":np.arange(offset+1,offset+size+1,dtype=np.int64),
            "OrderID":[f"ORD-{x:09d}" for x in rng.integers(1,max(2,n//2),size=size)],
            "OrderLineNumber":rng.integers(1,4,size=size),
            "OrderDate":dates,
            "CustomerKey":ck,"ProductKey":pk,"StoreKey":sk,
            "Quantity":qty,"UnitPrice":np.round(unit,2),
            "DiscountPct":discount,"GrossAmount":np.round(gross,2),
            "SalesAmount":total,"Currency":"USD",
            "SalesChannel":rng.choice(["In-Store","Online","Business Contract"],size=size,p=[.35,.5,.15]),
            "PaymentMethod":rng.choice(["Credit Card","Financing","Wire Transfer","Debit Card"],size=size),
            "ShipState": [store_state[int(x)] for x in sk],
        })
        if fmt=="parquet":
            out=path/f"FactSales_{offset//chunk_size:04d}.parquet"
            df.to_parquet(out,index=False)
        else:
            out=path/"FactSales.csv"
            df.to_csv(out,index=False,mode=mode,header=(mode=="w"))
            mode="a"
        print(f"Generated sales rows {offset+1:,}–{offset+size:,}")

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--output-dir",default="./cyberlife_data")
    ap.add_argument("--sales-rows",type=int,default=1_000_000)
    ap.add_argument("--customers",type=int,default=100_000)
    ap.add_argument("--products",type=int,default=140)
    ap.add_argument("--format",choices=["csv","parquet"],default="parquet")
    ap.add_argument("--chunk-size",type=int,default=100_000)
    ap.add_argument("--seed",type=int,default=42)
    args=ap.parse_args()
    out=Path(args.output_dir); out.mkdir(parents=True,exist_ok=True)
    products=make_products(args.products,args.seed)
    stores=make_stores(args.seed)
    customers=make_customers(args.customers,args.seed)
    for name,df in [("DimProduct",products),("DimStore",stores),("DimCustomer",customers)]:
        write_frame(df,out/f"{name}.{args.format}",args.format)
    generate_sales(out,args.sales_rows,customers,products,stores,args.seed,args.format,args.chunk_size)
    print(f"Done. Files written to: {out.resolve()}")

if __name__=="__main__":
    main()
