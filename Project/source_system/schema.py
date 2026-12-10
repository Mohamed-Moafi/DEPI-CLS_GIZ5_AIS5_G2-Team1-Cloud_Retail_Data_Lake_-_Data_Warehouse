"""
Schema and reference data of the mimicked CyberLife source system (an operational / OLTP-style database).

The source is deliberately NOT a star schema: it has normalized, operational tables
(customers 1-n addresses, products n-1 categories, orders 1-n order_items) with integer primary keys.
Turning this into a dimensional model is the job of the pipeline (notebooks 02 and 05), not of the source.
"""
from __future__ import annotations

SOURCE_NAME = "cyberlife-erp"
GENERATOR_VERSION = "2.0"

# what the "API" publishes: entity -> file format
ENTITY_FORMAT = {
    "customers": "csv",
    "customer_addresses": "csv",
    "product_categories": "json",
    "products": "json",
    "stores": "xlsx",
    "orders": "csv",
    "order_items": "csv",
}

COLUMNS = {
    "customers": ["customer_id", "customer_code", "first_name", "last_name", "email", "phone", "birth_date", "customer_type", "created_date"],
    "customer_addresses": ["address_id", "customer_id", "address_line1", "address_line2", "postal_code", "latitude", "longitude", "is_primary"],
    "product_categories": ["category_code", "category_name", "description"],
    "products": ["product_id", "sku", "product_name", "category_code", "description", "list_price", "launch_date", "is_active"],
    "stores": ["store_id", "store_code", "store_name", "state_code", "latitude", "longitude", "store_type", "open_date"],
    "orders": ["order_id", "customer_id", "store_id", "order_date", "sales_channel", "payment_method", "currency", "ship_state"],
    "order_items": ["order_item_id", "order_id", "line_number", "product_id", "quantity", "unit_price", "discount_pct", "line_total"],
}

MAX_ROWS_PER_CSV_FILE = 150_000

# product categories: code -> (name, description, price low, price high)
CATEGORIES = {
    "AP": ("Personal Assistant", "Companion and personal assistance androids", 45000, 85000),
    "RK": ("Law Enforcement & Military", "Investigation, policing, and tactical androids", 90000, 180000),
    "JS": ("Industrial", "Industrial, logistics, and heavy-work androids", 55000, 110000),
    "AX": ("Domestic Maintenance", "Housekeeping, cleaning, and home-maintenance androids", 25000, 55000),
    "PR": ("Caregiving", "Healthcare support and elder-care androids", 35000, 75000),
    "WR": ("Hospitality", "Retail, reception, and hospitality androids", 30000, 65000),
    "HM": ("Agriculture", "Agricultural and outdoor maintenance androids", 40000, 90000),
}

CUSTOMER_TYPES = ["Residential", "Business"]
STORE_TYPES = ["Retail", "Experience Center", "Business Sales"]
SALES_CHANNELS = ["In-Store", "Online", "Business Contract"]
PAYMENT_METHODS = ["Credit Card", "Financing", "Wire Transfer", "Debit Card"]

BIRTH_FORMATS = ["%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y", "%b %d, %Y", "%Y/%m/%d", "%m-%d-%y", "%d/%m/%Y", "%Y.%m.%d"]
BIRTH_FORMAT_WEIGHTS = [35, 20, 10, 8, 8, 7, 7, 5]

FIRST_NAMES = ["Connor", "Kara", "Markus", "Alice", "Luther", "North", "Simon", "Josh", "Hank", "Chloe", "Eden", "Daniel", "Ralph", "Gavin",
               "Amanda", "Carl", "Rose", "Zlatko", "Elijah", "Maya", "José", "Renée", "Zoë", "Noël", "Mary Ann", "Jean-Luc", "Sofia", "Liam",
               "Olivia", "Noah", "Emma", "Mateo", "Ava", "Lucas", "Mia", "Ethan", "Isabella", "Amir", "Fatima", "Wei", "Priya", "Kenji"]
LAST_NAMES = ["Anderson", "Stern", "Manfred", "Williams", "Reed", "Chen", "Patel", "Johnson", "Smith", "Garcia", "Brown", "Davis", "Miller",
              "Wilson", "Moore", "Taylor", "Thomas", "Jackson", "O'Brien", "D'Angelo", "Müller", "Muñoz", "Nuñez", "Smith-Jones", "St. John",
              "Nguyen", "Kim", "Singh", "Hassan", "Rossi", "Kowalski", "Fernández", "Lopez", "Walker", "Young", "King", "Wright"]
EMAIL_DOMAINS = ["example.com", "mail.example.org", "inbox.example.net", "post.example.com", "cyberlife-customers.example"]
STREETS = ["Maple", "Oak", "Cedar", "Pine", "Elm", "Washington", "Lake", "Hill", "Sunset", "Park", "River", "Church", "Main", "Highland",
           "Jefferson", "Lincoln", "Madison", "Franklin", "Willow", "Spring"]
STREET_SUFFIXES = ["St", "Ave", "Blvd", "Rd", "Ln", "Dr", "Way", "Ct"]
LINE2 = ["Apt {n}", "Suite {n}", "Unit {n}", "Floor {n}"]

# approximate city anchors: (city, state, latitude, longitude); customer coordinates jitter around these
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

# the 48 contiguous states; coordinates are approximate state centres used to place stores
STATE_CENTERS = {
    "AL": (32.8067, -86.7911), "AZ": (34.2744, -111.6602), "AR": (34.8938, -92.4426), "CA": (36.7783, -119.4179), "CO": (39.5501, -105.7821),
    "CT": (41.6032, -73.0877), "DE": (38.9108, -75.5277), "FL": (27.6648, -81.5158), "GA": (32.1656, -82.9001), "ID": (44.0682, -114.742),
    "IL": (40.6331, -89.3985), "IN": (40.2672, -86.1349), "IA": (41.878, -93.0977), "KS": (39.0119, -98.4842), "KY": (37.8393, -84.270),
    "LA": (30.9843, -91.9623), "ME": (45.2538, -69.4455), "MD": (39.0458, -76.6413), "MA": (42.4072, -71.3824), "MI": (44.3148, -85.6024),
    "MN": (46.7296, -94.6859), "MS": (32.3547, -89.3985), "MO": (37.9643, -91.8318), "MT": (46.8797, -110.3626), "NE": (41.4925, -99.9018),
    "NV": (38.8026, -116.4194), "NH": (43.1939, -71.5724), "NJ": (40.0583, -74.4057), "NM": (34.5199, -105.8701), "NY": (43.2994, -74.2179),
    "NC": (35.7596, -79.0193), "ND": (47.5515, -101.002), "OH": (40.4173, -82.9071), "OK": (35.0078, -97.0929), "OR": (43.8041, -120.5542),
    "PA": (41.2033, -77.1945), "RI": (41.5801, -71.4774), "SC": (33.8361, -81.1637), "SD": (43.9695, -99.9018), "TN": (35.5175, -86.5804),
    "TX": (31.9686, -99.9018), "UT": (39.321, -111.0937), "VT": (44.5588, -72.5778), "VA": (37.4316, -78.6569), "WA": (47.7511, -120.7401),
    "WV": (38.5976, -80.4549), "WI": (44.5, -89.5), "WY": (43.076, -107.2903),
}
