"""Generate synthetic retail CSV files matching the Bronze/Silver/Gold pipeline contract.

Produces six CSV files in the target output directory:
- stores.csv
- products.csv
- promotions.csv
- customers.csv
- dates.csv
- sales.csv

Default scale generates 10,000,000 sales rows in memory-bounded chunks. Use CLI
arguments (e.g. ``--sales-rows 1000 --output-dir ./tmp_raw``) for quick local runs.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timedelta
import os
from pathlib import Path
import random
import re

import numpy as np
import pandas as pd

# ------------------------------------------------------------------------------------------
# Configuration defaults & domain dictionaries
# ------------------------------------------------------------------------------------------
DEFAULT_N_SALES = 10_000_000
DEFAULT_N_CUSTOMERS = 200_000
DEFAULT_N_PRODUCTS = 2_000
DEFAULT_N_STORES = 200
DEFAULT_N_PROMOTIONS = 100
DEFAULT_RANDOM_SEED = 42
DEFAULT_CHUNK_SIZE = 500_000
DEFAULT_START_DATE = datetime(2023, 1, 1)

STORE_CHAINS = {
    "Supermarket": ["FreshMart", "CityFood", "DailyGrocer", "MarketPlace", "ValueSave", "GoodMart"],
    "Hypermarket": ["MegaMart", "SuperSaver", "GlobalHyper", "BigBox", "GiantStore", "PriceCutter"],
    "Convenience": ["QuickStop", "CornerShop", "EasyBuy", "OnTheRun", "MiniMarket", "FastShop"],
    "Department": ["CityCenter", "TheGalleria", "TownSquare", "UrbanMall", "GrandPlaza", "MetroStore"],
}
STORE_SUFFIXES = ["Center", "Plaza", "Market", "Point", "Hub", "Square", "Mart"]

REGION_CITY_MAP = {
    "North": ["New York", "Chicago", "Boston", "Seattle", "Detroit", "Minneapolis", "Buffalo", "Pittsburgh"],
    "South": ["Houston", "Dallas", "Miami", "Atlanta", "Austin", "Nashville", "Orlando", "San Antonio"],
    "East": ["Philadelphia", "Baltimore", "Charlotte", "Jacksonville", "Washington DC", "Tampa", "Richmond"],
    "West": ["Los Angeles", "San Francisco", "Phoenix", "San Diego", "Portland", "Las Vegas", "Sacramento"],
    "Central": ["Kansas City", "St. Louis", "Omaha", "Denver", "Cleveland", "Columbus", "Indianapolis", "Milwaukee"],
}
REGIONS = list(REGION_CITY_MAP.keys())

PROMO_TEMPLATES = {
    "Percentage": ["Spring Sale", "Summer Deal", "Winter Discount", "Flash Sale", "Clearance", "Happy Hour", "Member Special"],
    "Fixed Amount": ["Cashback", "Save $", "Discount Voucher", "Price Drop", "Instant Save", "Coupon Special"],
    "BOGO": ["Buy 1 Get 1 Free", "2 for 1", "3 for 2", "Multi-buy", "Double Up"],
    "Free Shipping": ["Free Delivery", "No Shipping Fee", "Shipping included", "Free Post"],
}

PRODUCT_NAMES = {
    "Electronics": ["Smartphone", "Laptop", "Headphones", "Smartwatch", "Tablet", "Monitor", "Speaker", "Camera", "Console", "Router"],
    "Home": ["Desk", "Chair", "Lamp", "Sofa", "Table", "Bed", "Cabinet", "Vacuum", "Blender", "Toaster"],
    "Sports": ["Shoes", "Tshirt", "Backpack", "Bike", "Ball", "Racket", "Dumbbells", "Mat", "Gloves", "Helmet"],
    "Kids": ["Doll", "Action Figure", "Puzzle", "Blocks", "Board Game", "Plushie", "Lego Set", "Cart", "Book", "Costume"],
    "Garden": ["Lawn Mower", "Hedge Trimmer", "Hose", "Shovel", "Rake", "Faucet", "Seeds", "Pot", "Fertilizer", "Gnome"],
}
PRODUCT_ADJECTIVES = ["Pro", "Plus", "Max", "Lite", "Ultra", "Mini", "Elite", "Core", "Prime", "Select", "Air", "Studio"]

BRANDS = {
    "Electronics": ["Sony", "Samsung", "Apple", "Philips", "LG", "Dell", "HP", "Asus", "Bose", "Logitech"],
    "Home": ["IKEA", "Tefal", "Bosch", "Electrolux", "Dyson", "Nespresso", "Kenwood", "Braun", "Rowenta", "DeLonghi"],
    "Sports": ["Nike", "Adidas", "Puma", "Reebok", "UnderArmour", "NewBalance", "Asics", "Jordan", "Mizuno", "Salomon"],
    "Kids": ["LEGO", "Fisher-Price", "Mattel", "Hasbro", "Playmobil", "Barbie", "HotWheels", "Nerf", "Cocomelon", "PawPatrol"],
    "Garden": ["Husqvarna", "Bosch", "Black and Decker", "Gardena", "Makita", "Stihl", "Fiskars", "Wolf", "Karcher"],
}

FIRST_NAMES_MALE = ["James", "John", "Robert", "Michael", "William", "David", "Richard", "Joseph", "Thomas", "Charles", "Daniel", "Matthew"]
FIRST_NAMES_FEMALE = ["Mary", "Patricia", "Jennifer", "Linda", "Elizabeth", "Barbara", "Susan", "Jessica", "Sarah", "Karen", "Lisa", "Nancy"]
LAST_NAMES = ["Smith", "Johnson", "Douglas", "Williams", "Brown", "Jones", "Garcia", "Middle", "Davis", "Rodriguez", "Martinez", "Hernandez", "Lopez"]

GENDERS = ["Male", "Female"]
EDUCATION = ["High School", "Bachelor", "Master", "PhD"]
MARITAL = ["Single", "Married", "Divorced", "Widowed"]
CONTACT_PREF = ["Email", "SMS", "Phone", "Mail"]
PAYMENT = ["Card", "Cash", "Bank Transfer", "Digital Wallet", "PayPal"]
CHANNELS = ["Online", "In-Store", "Mobile App", "Phone Order"]
STORE_TYPES = ["Supermarket", "Hypermarket", "Convenience", "Department"]
RETURN_REASONS = ["Defective", "Wrong item", "Not as described", "Changed mind", "Late delivery", "Other"]
CAT_NAMES = ["Electronics", "Home", "Sports", "Kids", "Garden"]

CATEGORY_CFG = {
    "Electronics": {"price_lo": 250, "price_hi": 600, "weight_lo": 0.3, "weight_hi": 3.0, "tax_rate": 0.21, "warranty_prob": 0.9, "return_rate_base": 0.03},
    "Home": {"price_lo": 80, "price_hi": 200, "weight_lo": 1.0, "weight_hi": 15.0, "tax_rate": 0.21, "warranty_prob": 0.5, "return_rate_base": 0.06},
    "Sports": {"price_lo": 40, "price_hi": 150, "weight_lo": 0.2, "weight_hi": 5.0, "tax_rate": 0.21, "warranty_prob": 0.3, "return_rate_base": 0.09},
    "Kids": {"price_lo": 15, "price_hi": 60, "weight_lo": 0.1, "weight_hi": 2.0, "tax_rate": 0.10, "warranty_prob": 0.2, "return_rate_base": 0.15},
    "Garden": {"price_lo": 30, "price_hi": 120, "weight_lo": 0.5, "weight_hi": 12.0, "tax_rate": 0.21, "warranty_prob": 0.6, "return_rate_base": 0.07},
}

SALES_COLUMNS = [
    "sales_id",
    "date_key",
    "product_id",
    "customer_id",
    "store_id",
    "promo_id",
    "qty",
    "unit_price",
    "tax_rate",
    "net_amount",
    "payment_method",
    "channel",
    "gross_value",
    "discount_amount",
    "tax_amount",
    "ship_cost",
    "is_return",
    "ship_weight",
    "discount_applied",
    "return_reason",
    "delivery_days",
    "hour",
]


def resolve_output_dir(output_dir: str | Path | None = None) -> Path:
    """Resolve target directory from explicit arg, env var, or repo-relative default."""
    if output_dir is not None:
        return Path(output_dir)
    env_output_dir = os.environ.get("RETAIL_DATA_OUTPUT_DIR")
    if env_output_dir:
        return Path(env_output_dir)
    if "__file__" in globals():
        repo_root = Path(__file__).resolve().parent.parent
        return repo_root / "data" / "raw"
    return Path.cwd() / "data" / "raw"


def generate_hours_vectorized(channels: np.ndarray, store_types: np.ndarray) -> np.ndarray:
    """Generate hour-of-day (0-23) distributions conditioned on sales channel and store type."""
    n = len(channels)
    hours = np.zeros(n, dtype=np.uint8)

    online_probs = np.array(
        [0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 0.02, 0.03, 0.04, 0.05, 0.05, 0.05, 0.05, 0.05, 0.06, 0.07, 0.08, 0.09, 0.09, 0.07, 0.05, 0.03, 0.02, 0.01]
    )
    online_probs /= online_probs.sum()

    mobile_probs = np.array(
        [0.01, 0.01, 0.01, 0.01, 0.02, 0.03, 0.05, 0.06, 0.07, 0.08, 0.08, 0.07, 0.07, 0.06, 0.06, 0.06, 0.05, 0.04, 0.03, 0.02, 0.02, 0.01, 0.01, 0.01]
    )
    mobile_probs /= mobile_probs.sum()

    phone_probs = np.zeros(24)
    phone_probs[9:21] = 1 / 12
    phone_probs /= phone_probs.sum()

    instore_default_probs = np.zeros(24)
    instore_default_probs[8:21] = 1 / 13
    instore_default_probs /= instore_default_probs.sum()

    instore_broad_probs = np.zeros(24)
    instore_broad_probs[6:23] = 1 / 17
    instore_broad_probs /= instore_broad_probs.sum()

    mask_online = channels == "Online"
    mask_mobile = channels == "Mobile App"
    mask_phone = channels == "Phone Order"
    mask_instore = channels == "In-Store"

    if mask_online.any():
        hours[mask_online] = np.random.choice(24, size=mask_online.sum(), p=online_probs)
    if mask_mobile.any():
        hours[mask_mobile] = np.random.choice(24, size=mask_mobile.sum(), p=mobile_probs)
    if mask_phone.any():
        hours[mask_phone] = np.random.choice(24, size=mask_phone.sum(), p=phone_probs)
    if mask_instore.any():
        broad_mask = np.isin(store_types[mask_instore], ["Convenience", "Hypermarket"])
        broad_idx = np.where(mask_instore)[0][broad_mask]
        default_idx = np.where(mask_instore)[0][~broad_mask]
        if len(broad_idx) > 0:
            hours[broad_idx] = np.random.choice(24, size=len(broad_idx), p=instore_broad_probs)
        if len(default_idx) > 0:
            hours[default_idx] = np.random.choice(24, size=len(default_idx), p=instore_default_probs)

    return np.clip(hours, 0, 23).astype(np.uint8)


def _generate_stores(n_stores: int, out_dir: Path) -> pd.DataFrame:
    print("Generating Stores...")
    store_ids = np.arange(1, n_stores + 1)
    store_data: list[tuple[str, str, str, str, str, str]] = []
    unique_names: set[str] = set()

    while len(unique_names) < n_stores:
        stype = str(np.random.choice(STORE_TYPES))
        reg = random.choice(REGIONS)
        city = random.choice(REGION_CITY_MAP[reg])
        chain = random.choice(STORE_CHAINS[stype])
        suffix = random.choice(STORE_SUFFIXES)
        name = f"{chain} {city} {suffix}"
        if name not in unique_names:
            unique_names.add(name)
            store_data.append((name, city, stype, reg, chain, suffix))

    types_arr = np.array([d[2] for d in store_data])
    store_sizem2 = np.where(
        types_arr == "Hypermarket",
        np.random.randint(2500, 5000, n_stores),
        np.where(
            types_arr == "Supermarket",
            np.random.randint(800, 2500, n_stores),
            np.where(
                types_arr == "Department",
                np.random.randint(1200, 3500, n_stores),
                np.random.randint(150, 800, n_stores),
            ),
        ),
    )
    store_staff = np.clip((store_sizem2 / 45 + np.random.normal(0, 8, n_stores)).astype(int), 3, 200)
    store_parking = np.clip((store_sizem2 / 25 + np.random.normal(0, 15, n_stores)).astype(int), 0, 500)
    store_rating = np.clip(
        2.0 + (store_staff / 200) * 0.8 + (store_parking / 500) * 0.5 + np.random.uniform(0, 1.2, n_stores),
        2.0,
        5.0,
    ).round(1)

    store_df = pd.DataFrame(
        {
            "store_id": store_ids,
            "store_name": [d[0] for d in store_data],
            "city": [d[1] for d in store_data],
            "store_type": [d[2] for d in store_data],
            "staff_count": store_staff,
            "size_m2": store_sizem2,
            "has_cafe": np.random.choice([0, 1], n_stores, p=[0.6, 0.4]),
            "opening_year": np.random.randint(1985, 2023, n_stores),
            "region": [d[3] for d in store_data],
            "renovation_year": np.random.choice(
                [0] + list(range(2010, 2024)),
                n_stores,
                p=[0.35] + [0.65 / 14] * 14,
            ),
            "parking_spots": store_parking,
            "store_rating": store_rating,
            "has_delivery_service": np.random.choice([0, 1], n_stores, p=[0.4, 0.6]),
            "floor_number": np.random.randint(1, 6, n_stores),
            "distance_to_city_center_km": np.random.uniform(0.5, 25.0, n_stores).round(1),
            "annual_rent_cost": (store_sizem2 * 12 * 1.5).round(2),
            "store_size_multiplier": np.random.lognormal(mean=0.5, sigma=1.2, size=n_stores).clip(0.1, 10.0).round(4),
        }
    )

    store_df["renovation_year"] = np.where(
        (store_df["renovation_year"] != 0) & (store_df["renovation_year"] < store_df["opening_year"]),
        store_df["opening_year"],
        store_df["renovation_year"],
    )

    store_df.to_csv(out_dir / "stores.csv", index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL)
    return store_df


def _generate_products(n_products: int, out_dir: Path) -> pd.DataFrame:
    print("Generating Products...")
    product_pool: list[tuple[str, str, str]] = []
    product_names_set: set[str] = set()

    while len(product_pool) < n_products * 1.5:
        cat = random.choice(CAT_NAMES)
        brand = random.choice(BRANDS[cat])
        adj = random.choice(PRODUCT_ADJECTIVES)
        noun = random.choice(PRODUCT_NAMES[cat])
        variant = str(
            np.random.choice(
                ["", "V2", "X", "Series 5", "Mk1", "2024", "Ltd", "Gen3"],
                p=[0.4, 0.1, 0.1, 0.1, 0.1, 0.1, 0.05, 0.05],
            )
        )
        name = f"{brand} {adj} {noun} {variant}".strip()
        if name not in product_names_set:
            product_names_set.add(name)
            product_pool.append((name, cat, brand))

    selected_products = product_pool[:n_products]
    product_ids = np.arange(1, n_products + 1)

    n_high = int(n_products * 0.05)
    n_std_end = int(n_products * 0.80)
    margins = np.zeros(n_products)
    margins[:n_high] = np.random.uniform(0.40, 0.55, n_high)
    margins[n_high:n_std_end] = np.random.uniform(0.20, 0.40, n_std_end - n_high)
    margins[n_std_end:] = np.random.uniform(-0.10, 0.20, n_products - n_std_end)
    np.random.shuffle(margins)

    product_unitprice: list[float] = []
    product_unitcost: list[float] = []
    for i, p_info in enumerate(selected_products):
        cfg = CATEGORY_CFG[p_info[1]]
        price = round(np.random.uniform(cfg["price_lo"], cfg["price_hi"]) * np.random.uniform(0.9, 1.5), 2)
        margin = margins[i]
        cost = round(price * (1.0 - margin), 2)
        if cost <= 0:
            cost = round(price * 0.75, 2)
            margins[i] = 0.25
        product_unitprice.append(price)
        product_unitcost.append(cost)

    product_df = pd.DataFrame(
        {
            "product_id": product_ids,
            "product_name": [p[0] for p in selected_products],
            "category": [p[1] for p in selected_products],
            "brand": [p[2] for p in selected_products],
            "unit_cost": product_unitcost,
            "unit_price": product_unitprice,
            "margin_pct": margins.round(4),
            "weight_kg": np.random.uniform(0.1, 15.0, n_products).round(2),
            "color": np.random.choice(["Red", "Blue", "Green", "Black", "White", "Gray", "Silver", "Gold"], n_products),
            "material": np.random.choice(["Plastic", "Metal", "Wood", "Glass", "Fabric"], n_products),
            "supplier_id": np.random.randint(1, 51, n_products),
            "is_active": np.random.choice([0, 1], n_products, p=[0.05, 0.95]),
            "min_stock": np.random.randint(2, 100, n_products),
            "tax_rate": np.array([CATEGORY_CFG[p[1]]["tax_rate"] for p in selected_products]).round(2),
            "has_warranty": np.random.choice([0, 1], n_products),
            "eco_friendly": np.random.choice([0, 1], n_products),
            "seasonality_factor": np.random.uniform(0.7, 1.3, n_products).round(2),
            "warranty_months": np.random.choice([0, 12, 24, 36], n_products),
            "eco_score": np.random.randint(20, 200, n_products),
            "release_year": np.random.randint(2018, 2026, n_products),
            "sku_count": np.random.randint(1, 10, n_products),
            "is_discontinued": np.random.choice([0, 1], n_products, p=[0.90, 0.10]),
            "product_rating": np.clip(1.0 + np.random.normal(3.0, 0.8, n_products), 1.0, 5.0).round(1),
            "stock_status": np.random.choice(["In Stock", "Low Stock", "Out of Stock"], n_products, p=[0.80, 0.15, 0.05]),
        }
    )
    product_df.to_csv(out_dir / "products.csv", index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL)
    return product_df


def _generate_promotions(
    n_promotions: int,
    start_date: datetime,
    end_date: datetime,
    out_dir: Path,
) -> pd.DataFrame:
    print("Generating Promotions...")
    promo_ids = np.arange(1, n_promotions + 1)
    promo_types = np.random.choice(["Percentage", "Fixed Amount", "BOGO", "Free Shipping"], n_promotions)

    max_start_offset = min(900, max(1, (end_date - start_date).days))
    promo_start_list = [start_date + timedelta(days=int(d)) for d in np.random.randint(0, max_start_offset, n_promotions)]
    promo_end_list = [
        min(ps + timedelta(days=int(d)), end_date)
        for ps, d in zip(promo_start_list, np.random.randint(15, 120, n_promotions))
    ]
    promo_isactive = np.array([1 if pe >= end_date else 0 for pe in promo_end_list])

    discount_pct = np.where(promo_types == "Percentage", np.random.uniform(0.10, 0.45, n_promotions).round(4), 0.0)
    discount_fixed = np.where(promo_types == "Fixed Amount", np.random.uniform(5, 50, n_promotions).round(2), 0.0)

    promo_names: list[str] = []
    for i in range(1, n_promotions + 1):
        ptype = promo_types[i - 1]
        template = random.choice(PROMO_TEMPLATES[ptype])
        year = random.choice([2023, 2024, 2025, 2026])
        segment = random.choice(["VIP", "New Customer", "Holiday", "Weekend", "Flash"])
        if ptype == "Percentage":
            pct_val = int(discount_pct[i - 1] * 100)
            name = f"{segment} {template} {pct_val}% ({year})"
        elif ptype == "Fixed Amount":
            amt_val = int(discount_fixed[i - 1])
            name = f"{segment} {template} ${amt_val} ({year})"
        else:
            name = f"{segment} {template} ({year})"
        promo_names.append(name[:150])

    promo_df = pd.DataFrame(
        {
            "promo_id": promo_ids,
            "promo_name": promo_names,
            "discount_pct": discount_pct,
            "discount_fixed": discount_fixed,
            "promo_type": promo_types,
            "is_active": promo_isactive,
            "min_spend": np.random.choice([0, 25, 50, 100], n_promotions),
            "channel": np.random.choice(["Online", "In-Store", "All"], n_promotions),
            "budget": np.random.uniform(1000, 50000, n_promotions).round(2),
            "start_date": [ps.strftime("%Y-%m-%d") for ps in promo_start_list],
            "end_date": [pe.strftime("%Y-%m-%d") for pe in promo_end_list],
            "target_audience": np.random.choice(["All", "Loyal", "New"], n_promotions),
            "max_discount_cap": np.random.uniform(10, 100, n_promotions).round(2),
            "is_stackable": np.random.choice([0, 1], n_promotions),
            "redemption_rate": np.random.uniform(0.01, 0.30, n_promotions).round(3),
            "code_required": np.random.choice([0, 1], n_promotions),
            "promo_uplift_factor": np.random.uniform(1.0, 2.0, n_promotions).round(3),
        }
    )

    no_promo = pd.DataFrame(
        [
            {
                "promo_id": 0,
                "promo_name": "No Promotion",
                "discount_pct": 0.0,
                "discount_fixed": 0.0,
                "promo_type": "None",
                "is_active": 1,
                "min_spend": 0,
                "channel": "All",
                "budget": 0.0,
                "start_date": start_date.strftime("%Y-%m-%d"),
                "end_date": end_date.strftime("%Y-%m-%d"),
                "target_audience": "All",
                "max_discount_cap": 0.0,
                "is_stackable": 0,
                "redemption_rate": 0.0,
                "code_required": 0,
                "promo_uplift_factor": 1.0,
            }
        ]
    )
    promo_df = pd.concat([no_promo, promo_df], ignore_index=True)
    promo_df.to_csv(out_dir / "promotions.csv", index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL)
    return promo_df


def _generate_customers(n_customers: int, start_date: datetime, out_dir: Path) -> pd.DataFrame:
    print("Generating Customers...")
    customer_ids = np.arange(1, n_customers + 1)

    genders_chosen = np.random.choice(GENDERS, n_customers)
    male_first_pool = np.random.choice(FIRST_NAMES_MALE, n_customers)
    female_first_pool = np.random.choice(FIRST_NAMES_FEMALE, n_customers)
    last_names_pool = np.random.choice(LAST_NAMES, n_customers)
    first_names_chosen = np.where(genders_chosen == "Male", male_first_pool, female_first_pool)

    fullnames: list[str] = []
    emails: list[str] = []
    name_tracker: dict[str, int] = {}

    for idx in range(n_customers):
        first_n = str(first_names_chosen[idx])
        last_n = str(last_names_pool[idx])
        fullname = f"{first_n} {last_n}"

        clean_first = re.sub(r"[^a-zA-Z0-9]", "", first_n).lower()
        clean_last = re.sub(r"[^a-zA-Z0-9]", "", last_n).lower()

        if fullname in name_tracker:
            count = name_tracker[fullname]
            name_tracker[fullname] += 1
            email = f"{clean_first}.{clean_last}{count}@example.com"
        else:
            name_tracker[fullname] = 1
            email = f"{clean_first}.{clean_last}@example.com"

        fullnames.append(fullname)
        emails.append(email)

    customer_df = pd.DataFrame(
        {
            "customer_id": customer_ids,
            "full_name": fullnames,
            "email_address": emails,
            "age": np.random.randint(18, 76, n_customers),
            "gender": genders_chosen,
            "city": np.random.choice(sum(REGION_CITY_MAP.values(), []), n_customers),
            "loyalty_tier": np.random.choice(["Bronze", "Silver", "Gold", "Platinum"], n_customers, p=[0.5, 0.3, 0.15, 0.05]),
            "loyalty_points": np.random.randint(0, 1000, n_customers),
            "is_active": np.random.choice([0, 1], n_customers, p=[0.1, 0.9]),
            "preferred_language": np.random.choice(["en", "de", "fr"], n_customers),
            "total_spend": np.random.uniform(10, 5000, n_customers).round(2),
            "registration_date": (start_date + pd.to_timedelta(np.random.randint(0, 1000, n_customers), unit="D")).strftime(
                "%Y-%m-%d"
            ),
            "annual_income": np.random.uniform(20000, 150000, n_customers).round(2),
            "income_bracket": np.random.choice(["Low", "Medium", "High"], n_customers),
            "education_level": np.random.choice(EDUCATION, n_customers),
            "marital_status": np.random.choice(MARITAL, n_customers),
            "children_count": np.random.randint(0, 5, n_customers),
            "loyalty_segment": np.random.choice(["Bronze", "Silver", "Gold", "Platinum"], n_customers),
            "satisfaction_score": np.random.uniform(1.0, 5.0, n_customers).round(1),
            "days_since_last_purchase": np.random.randint(-1, 365, n_customers),
            "has_subscription": np.random.choice([0, 1], n_customers),
            "preferred_contact_method": np.random.choice(CONTACT_PREF, n_customers),
            "spend_multiplier": np.random.uniform(0.5, 2.5, n_customers).round(3),
        }
    )
    customer_df.to_csv(out_dir / "customers.csv", index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL)
    return customer_df


def _generate_dates(start_date: datetime, end_date: datetime, out_dir: Path) -> tuple[pd.DataFrame, pd.DatetimeIndex]:
    print("Generating Dates...")
    dates = pd.date_range(start_date, end_date, freq="D")
    date_df = pd.DataFrame(
        {
            "date_key": dates.strftime("%Y%m%d").astype(int),
            "full_date": dates.strftime("%Y-%m-%d"),
            "year": dates.year.astype(int),
            "quarter_number": dates.quarter.astype(int),
            "quarter_name": "Q" + dates.quarter.astype(str),
            "month_number": dates.month.astype(int),
            "month_name": dates.month_name(),
            "weekday_number": (dates.dayofweek + 1).astype(int),
            "weekday_name": dates.day_name(),
            "is_weekend": (dates.dayofweek >= 5).astype(int),
            "year_month": dates.strftime("%Y-%m"),
            "year_month_number": (dates.year * 100 + dates.month).astype(int),
            "year_quarter": dates.year.astype(str) + "-Q" + dates.quarter.astype(str),
            "year_quarter_number": (dates.year * 10 + dates.quarter).astype(int),
            "year_week": dates.strftime("%Y-W%W"),
            "year_week_number": dates.isocalendar().week.astype(int) + dates.year * 100,
            "is_holiday": np.isin(dates.month, [12, 1]).astype(int),
        }
    )
    date_df.to_csv(out_dir / "dates.csv", index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL)
    return date_df, dates


def _generate_sales(
    n_sales: int,
    chunk_size: int,
    dates: pd.DatetimeIndex,
    date_df: pd.DataFrame,
    product_df: pd.DataFrame,
    customer_df: pd.DataFrame,
    store_df: pd.DataFrame,
    promo_df: pd.DataFrame,
    out_dir: Path,
) -> None:
    print("Simulating structured market trends and correlations...")
    n_dates = len(dates)

    idx_24 = int(n_dates * 0.24)
    idx_35 = int(n_dates * 0.35)
    idx_45 = int(n_dates * 0.45)
    idx_55 = int(n_dates * 0.55)
    idx_75 = int(n_dates * 0.75)

    trend = np.zeros(n_dates)
    trend[:idx_24] = np.linspace(20000, 35000, idx_24)
    trend[idx_24:idx_35] = np.linspace(35000, 45000, idx_35 - idx_24)
    trend[idx_35:idx_45] = np.linspace(45000, 73000, idx_45 - idx_35)
    trend[idx_45:idx_55] = np.linspace(73000, 55000, idx_55 - idx_45)
    trend[idx_55:idx_75] = np.linspace(55000, 120000, idx_75 - idx_55)
    trend[idx_75:] = np.linspace(120000, 64000, n_dates - idx_75)

    window = min(7, n_dates)
    if window >= 2:
        ma = np.convolve(trend, np.ones(window) / window, mode="same")
        ma[: window // 2] = trend[: window // 2]
        ma[-(window // 2) :] = trend[-(window // 2) :]
        smooth_trend = ma
    else:
        smooth_trend = trend

    drift_rates = np.zeros(n_dates)
    for i in range(1, n_dates):
        if smooth_trend[i - 1] != 0:
            drift_rates[i] = (smooth_trend[i] - smooth_trend[i - 1]) / smooth_trend[i - 1]

    volatility = 0.02
    noise = np.random.normal(0, 1, n_dates)
    smoothed_noise = np.convolve(noise, np.ones(3) / 3, mode="same") if n_dates >= 3 else noise
    final_values = np.zeros(n_dates)
    final_values[0] = smooth_trend[0]

    for i in range(1, n_dates):
        daily_change = drift_rates[i] + volatility * smoothed_noise[i]
        final_values[i] = final_values[i - 1] * (1 + daily_change)

    daily_net_sales_target = np.maximum(np.round(final_values).astype(int), 1000)

    print(f"Pre-generating vectorized indices for the {n_sales:,}-row fact table...")
    product_ids_arr = product_df["product_id"].values
    customer_ids_arr = customer_df["customer_id"].values
    store_ids_arr = store_df["store_id"].values
    promo_ids_arr = promo_df[promo_df["promo_id"] > 0]["promo_id"].values
    datekeys = date_df["date_key"].values

    unitprices_dict = product_df.set_index("product_id")["unit_price"].to_dict()
    taxrates_dict = product_df.set_index("product_id")["tax_rate"].to_dict()
    weights_dict = product_df.set_index("product_id")["weight_kg"].to_dict()
    promo_pct_dict = promo_df.set_index("promo_id")["discount_pct"].to_dict()
    promo_fixed_dict = promo_df.set_index("promo_id")["discount_fixed"].to_dict()
    store_types_dict = store_df.set_index("store_id")["store_type"].to_dict()
    cust_multipliers_dict = customer_df.set_index("customer_id")["spend_multiplier"].to_dict()

    cat_to_idx = {cat: i for i, cat in enumerate(CAT_NAMES)}
    prod_cat_indices = np.array([cat_to_idx[cat] for cat in product_df["category"]])

    seasonality_matrix = np.array(
        [
            [1.3, 1.0, 0.8, 0.8, 0.9, 0.9, 0.9, 0.9, 1.0, 1.1, 1.6, 2.0],
            [0.9, 0.9, 1.0, 1.0, 1.1, 1.0, 0.9, 0.9, 1.3, 1.4, 1.2, 1.0],
            [0.7, 0.8, 1.1, 1.3, 1.5, 1.6, 1.6, 1.5, 1.2, 0.9, 0.7, 0.7],
            [0.6, 0.7, 0.8, 0.9, 1.0, 0.9, 0.8, 0.8, 0.9, 1.1, 1.8, 2.5],
            [0.2, 0.3, 1.2, 1.8, 2.0, 1.9, 1.7, 1.4, 0.9, 0.5, 0.2, 0.2],
        ]
    )
    prod_seasonality_matrix = seasonality_matrix[prod_cat_indices]

    electronics_ids = product_df[product_df["category"] == "Electronics"]["product_id"].values
    home_ids = product_df[product_df["category"] == "Home"]["product_id"].values
    pair1_a, pair1_b = (
        (electronics_ids[0], electronics_ids[1])
        if len(electronics_ids) > 1
        else (product_ids_arr[0], product_ids_arr[-1])
    )
    pair2_a, pair2_b = (
        (home_ids[0], home_ids[1])
        if len(home_ids) > 1
        else (product_ids_arr[0], product_ids_arr[-1])
    )

    daily_trans_allocation = np.floor(
        n_sales * (daily_net_sales_target / daily_net_sales_target.sum())
    ).astype(int)
    daily_trans_allocation[0] += n_sales - daily_trans_allocation.sum()

    all_products = np.random.choice(product_ids_arr, n_sales)
    all_customers = np.random.choice(customer_ids_arr, n_sales)
    all_stores = np.random.choice(store_ids_arr, n_sales)
    all_promo_has = np.random.choice([0, 1], n_sales, p=[0.70, 0.30])
    all_promos_raw = np.random.choice(promo_ids_arr, n_sales)
    all_promos = np.where(all_promo_has == 1, all_promos_raw, 0)

    f_path = out_dir / "sales.csv"
    if f_path.exists():
        f_path.unlink()

    pd.DataFrame(columns=SALES_COLUMNS).to_csv(f_path, index=False)

    sales_id_cursor = 1
    current_buffer: list[pd.DataFrame] = []

    for day_idx in range(n_dates):
        n_tr = int(daily_trans_allocation[day_idx])
        if n_tr == 0:
            continue

        datekey = datekeys[day_idx]
        target = daily_net_sales_target[day_idx]
        month_idx = dates[day_idx].month - 1

        prod_choices = all_products[sales_id_cursor - 1 : sales_id_cursor - 1 + n_tr].copy()
        cust_choices = all_customers[sales_id_cursor - 1 : sales_id_cursor - 1 + n_tr].copy()
        store_choices = all_stores[sales_id_cursor - 1 : sales_id_cursor - 1 + n_tr].copy()
        promo_choices = all_promos[sales_id_cursor - 1 : sales_id_cursor - 1 + n_tr].copy()

        prod_seasonal_mults = prod_seasonality_matrix[prod_choices - 1, month_idx]

        unit_prices = np.array([unitprices_dict[p] for p in prod_choices])
        tax_rates = np.array([taxrates_dict[p] for p in prod_choices])
        weights = np.array([weights_dict[p] for p in prod_choices])
        disc_pcts = np.array([promo_pct_dict[pr] for pr in promo_choices])
        disc_fixed = np.array([promo_fixed_dict[pr] for pr in promo_choices])

        if n_tr > 100:
            inject_size = int(n_tr * 0.015)
            idx_to_pair1 = np.arange(0, inject_size * 2, 2)
            prod_choices[idx_to_pair1] = pair1_a
            prod_choices[idx_to_pair1 + 1] = pair1_b
            cust_choices[idx_to_pair1 + 1] = cust_choices[idx_to_pair1]

            idx_to_pair2 = np.arange(inject_size * 2, inject_size * 4, 2)
            prod_choices[idx_to_pair2] = pair2_a
            prod_choices[idx_to_pair2 + 1] = pair2_b
            cust_choices[idx_to_pair2 + 1] = cust_choices[idx_to_pair2]

        cust_mults = np.array([cust_multipliers_dict[c] for c in cust_choices])

        demand_multiplier = prod_seasonal_mults * cust_mults * (1.0 + (disc_pcts * 3.5))
        raw_qty = np.maximum(np.random.poisson(1.5 * demand_multiplier) + 1, 1)

        gross_temp = raw_qty * unit_prices
        disc_temp = np.minimum((gross_temp * disc_pcts) + (raw_qty * disc_fixed), gross_temp)
        net_before_tax_temp = gross_temp - disc_temp
        net_temp = net_before_tax_temp + (net_before_tax_temp * tax_rates)

        total_net = net_temp.sum()
        scale_factor = (target / total_net) if total_net > 0 else 1.0
        scaled_qty = np.maximum(np.round(raw_qty * scale_factor).astype(int), 1)

        gross = scaled_qty * unit_prices
        disc_amount = np.minimum((gross * disc_pcts) + (scaled_qty * disc_fixed), gross).round(2)
        discountapplied = (disc_amount > 0.00).astype(int)

        net_before_tax = gross - disc_amount
        tax = net_before_tax * tax_rates
        net_sales = net_before_tax + tax

        channel = np.random.choice(CHANNELS, n_tr, p=[0.5, 0.3, 0.15, 0.05])
        payment = np.random.choice(PAYMENT, n_tr)
        is_online = np.isin(channel, ["Online", "Mobile App"])

        delivery_days = np.zeros(n_tr, dtype=int)
        if is_online.any():
            delivery_days[is_online] = np.random.negative_binomial(2, 0.4, size=is_online.sum()) + 1
        delivery_days = np.clip(delivery_days, 0, 10)

        return_modifier = np.ones(n_tr)
        return_modifier += np.where(delivery_days > 5, 0.05, 0.0)
        return_modifier += np.where(disc_pcts > 0.25, 0.04, 0.0)

        base_return_prob = np.where(
            channel == "Online", 0.06, np.where(channel == "Mobile App", 0.05, 0.015)
        )
        final_return_prob = np.clip(base_return_prob + return_modifier - 1.0, 0.01, 0.25)
        is_return = (np.random.random(n_tr) < final_return_prob).astype(int)

        shipcost = np.where((is_online) & (is_return == 0), (weights * scaled_qty * 0.5).round(2), 0.0)

        return_reason_arr = np.full(n_tr, "No return", dtype=object)
        mask_ret = is_return == 1
        if mask_ret.any():
            return_reason_arr[mask_ret] = np.random.choice(RETURN_REASONS, mask_ret.sum())

        gross = np.where(is_return == 1, -gross, gross)
        net_sales = np.where(is_return == 1, -net_sales, net_sales)
        disc_amount = np.where(is_return == 1, -disc_amount, disc_amount)
        tax = np.where(is_return == 1, -tax, tax)

        store_types_for_rows = np.array([store_types_dict[s] for s in store_choices])
        hour_arr = generate_hours_vectorized(channel, store_types_for_rows)

        batch_df = pd.DataFrame(
            {
                "sales_id": np.arange(sales_id_cursor, sales_id_cursor + n_tr),
                "date_key": datekey,
                "product_id": prod_choices,
                "customer_id": cust_choices,
                "store_id": store_choices,
                "promo_id": promo_choices,
                "qty": scaled_qty,
                "unit_price": unit_prices,
                "tax_rate": tax_rates,
                "net_amount": net_sales,
                "payment_method": payment,
                "channel": channel,
                "gross_value": gross,
                "discount_amount": disc_amount,
                "tax_amount": tax,
                "ship_cost": shipcost,
                "is_return": is_return,
                "ship_weight": weights * scaled_qty,
                "discount_applied": discountapplied,
                "return_reason": return_reason_arr,
                "delivery_days": delivery_days,
                "hour": hour_arr,
            }
        )

        current_buffer.append(batch_df)
        sales_id_cursor += n_tr

        if sum(len(df) for df in current_buffer) >= chunk_size:
            combined_batch = pd.concat(current_buffer)
            combined_batch.to_csv(
                f_path,
                mode="a",
                header=False,
                index=False,
                quoting=csv.QUOTE_MINIMAL,
                float_format="%.2f",
            )
            current_buffer.clear()
            print(f"Progress: {sales_id_cursor - 1:,} / {n_sales:,} rows output completed.")

    if current_buffer:
        combined_batch = pd.concat(current_buffer)
        combined_batch.to_csv(
            f_path,
            mode="a",
            header=False,
            index=False,
            quoting=csv.QUOTE_MINIMAL,
            float_format="%.2f",
        )


def generate_retail_dataset(
    output_dir: str | Path | None = None,
    *,
    n_sales: int = DEFAULT_N_SALES,
    n_customers: int = DEFAULT_N_CUSTOMERS,
    n_products: int = DEFAULT_N_PRODUCTS,
    n_stores: int = DEFAULT_N_STORES,
    n_promotions: int = DEFAULT_N_PROMOTIONS,
    seed: int | None = DEFAULT_RANDOM_SEED,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    start_date: datetime = DEFAULT_START_DATE,
    end_date: datetime | None = None,
) -> Path:
    """Generate the full 6-file synthetic retail dataset and return the output directory."""
    if seed is not None:
        np.random.seed(seed)
        random.seed(seed)

    resolved_end_date = (
        end_date
        if end_date is not None
        else datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    )
    if resolved_end_date < start_date:
        raise ValueError(f"end_date ({resolved_end_date}) must be >= start_date ({start_date})")

    out_dir = resolve_output_dir(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"Target output directory resolved to: {out_dir}")

    store_df = _generate_stores(n_stores, out_dir)
    product_df = _generate_products(n_products, out_dir)
    promo_df = _generate_promotions(n_promotions, start_date, resolved_end_date, out_dir)
    customer_df = _generate_customers(n_customers, start_date, out_dir)
    date_df, dates = _generate_dates(start_date, resolved_end_date, out_dir)
    _generate_sales(
        n_sales=n_sales,
        chunk_size=chunk_size,
        dates=dates,
        date_df=date_df,
        product_df=product_df,
        customer_df=customer_df,
        store_df=store_df,
        promo_df=promo_df,
        out_dir=out_dir,
    )

    print(f"\nSynthetic datasets successfully written to {out_dir}.")
    print("Dimensions: stores, products, promotions, customers, dates.")
    print(f"Fact: sales with {n_sales:,} rows.")
    print("Data generation completed.")
    return out_dir


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate synthetic retail CSV files.")
    parser.add_argument("--output-dir", type=Path, default=None, help="Target directory for CSV files.")
    parser.add_argument("--sales-rows", type=int, default=DEFAULT_N_SALES, help="Number of rows in sales.csv.")
    parser.add_argument("--customers", type=int, default=DEFAULT_N_CUSTOMERS, help="Number of customers.")
    parser.add_argument("--products", type=int, default=DEFAULT_N_PRODUCTS, help="Number of products.")
    parser.add_argument("--stores", type=int, default=DEFAULT_N_STORES, help="Number of stores.")
    parser.add_argument("--promotions", type=int, default=DEFAULT_N_PROMOTIONS, help="Number of promotions.")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE, help="Sales CSV write batch size.")
    parser.add_argument("--seed", type=int, default=DEFAULT_RANDOM_SEED, help="Random seed.")
    parser.add_argument(
        "--end-date",
        type=lambda s: datetime.strptime(s, "%Y-%m-%d"),
        default=None,
        help="Inclusive end date (YYYY-MM-DD). Defaults to today.",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    generate_retail_dataset(
        output_dir=args.output_dir,
        n_sales=args.sales_rows,
        n_customers=args.customers,
        n_products=args.products,
        n_stores=args.stores,
        n_promotions=args.promotions,
        seed=args.seed,
        chunk_size=args.chunk_size,
        end_date=args.end_date,
    )


if __name__ == "__main__":
    main()
