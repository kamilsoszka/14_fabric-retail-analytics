"""Generate synthetic retail CSV files matching the Bronze/Silver/Gold pipeline contract.

Produces six CSV files using only the Python standard library:
stores.csv, products.csv, promotions.csv, customers.csv, dates.csv, sales.csv.
"""

import argparse
import csv
import math
import os
import random
import re
from datetime import datetime, timedelta
from pathlib import Path

DEFAULT_N_SALES = 10_000_000
DEFAULT_N_CUSTOMERS = 200_000
DEFAULT_N_PRODUCTS = 2_000
DEFAULT_N_STORES = 200
DEFAULT_N_PROMOTIONS = 100
DEFAULT_RANDOM_SEED = 42
DEFAULT_START_DATE = datetime(2023, 1, 1)

STORE_CHAINS = {
    "Supermarket": ["FreshMart", "CityFood", "DailyGrocer", "MarketPlace", "ValueSave"],
    "Hypermarket": ["MegaMart", "SuperSaver", "GlobalHyper", "BigBox", "GiantStore"],
    "Convenience": ["QuickStop", "CornerShop", "EasyBuy", "OnTheRun", "MiniMarket"],
    "Department": ["CityCenter", "TheGalleria", "TownSquare", "UrbanMall", "GrandPlaza"],
}
STORE_SUFFIXES = ["Center", "Plaza", "Market", "Point", "Hub", "Square", "Mart"]

REGION_CITY_MAP = {
    "North": ["New York", "Chicago", "Boston", "Seattle", "Detroit", "Minneapolis"],
    "South": ["Houston", "Dallas", "Miami", "Atlanta", "Austin", "Nashville"],
    "East": ["Philadelphia", "Baltimore", "Charlotte", "Washington DC", "Tampa"],
    "West": ["Los Angeles", "San Francisco", "Phoenix", "San Diego", "Portland"],
    "Central": ["Kansas City", "St. Louis", "Omaha", "Denver", "Columbus"],
}
REGIONS = list(REGION_CITY_MAP.keys())
ALL_CITIES = [city for cities in REGION_CITY_MAP.values() for city in cities]

PROMO_TEMPLATES = {
    "Percentage": ["Spring Sale", "Summer Deal", "Winter Discount", "Flash Sale"],
    "Fixed Amount": ["Cashback", "Discount Voucher", "Price Drop", "Instant Save"],
    "BOGO": ["Buy 1 Get 1 Free", "2 for 1", "3 for 2", "Multi-buy"],
    "Free Shipping": ["Free Delivery", "No Shipping Fee", "Free Post"],
}

PRODUCT_NAMES = {
    "Electronics": ["Smartphone", "Laptop", "Headphones", "Smartwatch", "Tablet", "Monitor"],
    "Home": ["Desk", "Chair", "Lamp", "Sofa", "Table", "Vacuum", "Blender"],
    "Sports": ["Shoes", "Tshirt", "Backpack", "Bike", "Ball", "Racket", "Helmet"],
    "Kids": ["Doll", "Action Figure", "Puzzle", "Blocks", "Board Game", "Lego Set"],
    "Garden": ["Lawn Mower", "Hedge Trimmer", "Hose", "Shovel", "Rake", "Seeds"],
}
PRODUCT_ADJECTIVES = ["Pro", "Plus", "Max", "Lite", "Ultra", "Mini", "Elite", "Core", "Prime"]
PRODUCT_VARIANTS = ["", "V2", "X", "Series 5", "Mk1", "2024", "Ltd", "Gen3"]

BRANDS = {
    "Electronics": ["Sony", "Samsung", "Apple", "Philips", "LG", "Dell", "HP", "Asus"],
    "Home": ["IKEA", "Tefal", "Bosch", "Electrolux", "Dyson", "Nespresso", "Braun"],
    "Sports": ["Nike", "Adidas", "Puma", "Reebok", "UnderArmour", "NewBalance", "Asics"],
    "Kids": ["LEGO", "Fisher-Price", "Mattel", "Hasbro", "Playmobil", "Barbie"],
    "Garden": ["Husqvarna", "Bosch", "Gardena", "Makita", "Stihl", "Fiskars", "Karcher"],
}

FIRST_NAMES_MALE = ["James", "John", "Robert", "Michael", "William", "David", "Thomas"]
FIRST_NAMES_FEMALE = ["Mary", "Patricia", "Jennifer", "Linda", "Elizabeth", "Sarah", "Lisa"]
LAST_NAMES = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Davis", "Lopez"]

EDUCATION = ["High School", "Bachelor", "Master", "PhD"]
MARITAL = ["Single", "Married", "Divorced", "Widowed"]
CONTACT_PREF = ["Email", "SMS", "Phone", "Mail"]
PAYMENT = ["Card", "Cash", "Bank Transfer", "Digital Wallet", "PayPal"]
CHANNELS = ["Online", "In-Store", "Mobile App", "Phone Order"]
CHANNEL_WEIGHTS = [0.50, 0.30, 0.15, 0.05]
STORE_TYPES = ["Supermarket", "Hypermarket", "Convenience", "Department"]
RETURN_REASONS = ["Defective", "Wrong item", "Not as described", "Changed mind", "Other"]
CAT_NAMES = ["Electronics", "Home", "Sports", "Kids", "Garden"]

CATEGORY_CFG = {
    "Electronics": {"price_lo": 250, "price_hi": 600, "tax_rate": 0.21},
    "Home": {"price_lo": 80, "price_hi": 200, "tax_rate": 0.21},
    "Sports": {"price_lo": 40, "price_hi": 150, "tax_rate": 0.21},
    "Kids": {"price_lo": 15, "price_hi": 60, "tax_rate": 0.10},
    "Garden": {"price_lo": 30, "price_hi": 120, "tax_rate": 0.21},
}

SEASONALITY = {
    "Electronics": [1.3, 1.0, 0.8, 0.8, 0.9, 0.9, 0.9, 0.9, 1.0, 1.1, 1.6, 2.0],
    "Home": [0.9, 0.9, 1.0, 1.0, 1.1, 1.0, 0.9, 0.9, 1.3, 1.4, 1.2, 1.0],
    "Sports": [0.7, 0.8, 1.1, 1.3, 1.5, 1.6, 1.6, 1.5, 1.2, 0.9, 0.7, 0.7],
    "Kids": [0.6, 0.7, 0.8, 0.9, 1.0, 0.9, 0.8, 0.8, 0.9, 1.1, 1.8, 2.5],
    "Garden": [0.2, 0.3, 1.2, 1.8, 2.0, 1.9, 1.7, 1.4, 0.9, 0.5, 0.2, 0.2],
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
    return Path(__file__).resolve().parent.parent / "data" / "raw"


def _write_csv(path: Path, header: list[str], rows: list[list[object]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def _generate_stores(rng: random.Random, n_stores: int, out_dir: Path) -> list[str]:
    header = [
        "store_id",
        "store_name",
        "city",
        "store_type",
        "staff_count",
        "size_m2",
        "has_cafe",
        "opening_year",
        "region",
        "renovation_year",
        "parking_spots",
        "store_rating",
        "has_delivery_service",
        "floor_number",
        "distance_to_city_center_km",
        "annual_rent_cost",
        "store_size_multiplier",
    ]
    rows: list[list[object]] = []
    store_types: list[str] = []
    seen_names: set[str] = set()
    reno_pool = [0] + list(range(2010, 2024))

    for store_id in range(1, n_stores + 1):
        while True:
            stype = rng.choice(STORE_TYPES)
            reg = rng.choice(REGIONS)
            city = rng.choice(REGION_CITY_MAP[reg])
            chain = rng.choice(STORE_CHAINS[stype])
            suffix = rng.choice(STORE_SUFFIXES)
            name = f"{chain} {city} {suffix}"
            if name not in seen_names:
                seen_names.add(name)
                break

        if stype == "Hypermarket":
            size_m2 = rng.randint(2500, 5000)
        elif stype == "Supermarket":
            size_m2 = rng.randint(800, 2500)
        elif stype == "Department":
            size_m2 = rng.randint(1200, 3500)
        else:
            size_m2 = rng.randint(150, 800)

        staff = max(3, min(200, int(size_m2 / 45 + rng.gauss(0, 8))))
        parking = max(0, min(500, int(size_m2 / 25 + rng.gauss(0, 15))))
        rating = round(
            max(2.0, min(5.0, 2.0 + (staff / 200) * 0.8 + rng.uniform(0, 1.2))),
            1,
        )
        opening_year = rng.randint(1985, 2022)
        reno_year = 0 if rng.random() < 0.35 else rng.choice(reno_pool[1:])
        if reno_year != 0 and reno_year < opening_year:
            reno_year = opening_year

        multiplier = round(max(0.1, min(10.0, rng.lognormvariate(0.5, 1.2))), 4)
        rows.append(
            [
                store_id,
                name,
                city,
                stype,
                staff,
                size_m2,
                1 if rng.random() < 0.4 else 0,
                opening_year,
                reg,
                reno_year,
                parking,
                rating,
                1 if rng.random() < 0.6 else 0,
                rng.randint(1, 5),
                round(rng.uniform(0.5, 25.0), 1),
                round(size_m2 * 18.0, 2),
                multiplier,
            ]
        )
        store_types.append(stype)

    _write_csv(out_dir / "stores.csv", header, rows)
    return store_types


def _generate_products(
    rng: random.Random,
    n_products: int,
    out_dir: Path,
) -> list[tuple[str, float, float, float]]:
    header = [
        "product_id",
        "product_name",
        "category",
        "brand",
        "unit_cost",
        "unit_price",
        "margin_pct",
        "weight_kg",
        "color",
        "material",
        "supplier_id",
        "is_active",
        "min_stock",
        "tax_rate",
        "has_warranty",
        "eco_friendly",
        "seasonality_factor",
        "warranty_months",
        "eco_score",
        "release_year",
        "sku_count",
        "is_discontinued",
        "product_rating",
        "stock_status",
    ]
    colors = ["Red", "Blue", "Green", "Black", "White", "Gray", "Silver", "Gold"]
    materials = ["Plastic", "Metal", "Wood", "Glass", "Fabric"]
    statuses = ["In Stock", "Low Stock", "Out of Stock"]

    seen_names: set[str] = set()
    rows: list[list[object]] = []
    meta: list[tuple[str, float, float, float]] = []

    for product_id in range(1, n_products + 1):
        while True:
            cat = rng.choice(CAT_NAMES)
            brand = rng.choice(BRANDS[cat])
            adj = rng.choice(PRODUCT_ADJECTIVES)
            noun = rng.choice(PRODUCT_NAMES[cat])
            variant = rng.choice(PRODUCT_VARIANTS)
            name = f"{brand} {adj} {noun} {variant}".strip()
            if name not in seen_names:
                seen_names.add(name)
                break

        cfg = CATEGORY_CFG[cat]
        price = round(rng.uniform(cfg["price_lo"], cfg["price_hi"]) * rng.uniform(0.9, 1.5), 2)
        margin = rng.uniform(0.20, 0.45)
        cost = round(price * (1.0 - margin), 2)
        weight = round(rng.uniform(0.1, 15.0), 2)
        tax_rate = cfg["tax_rate"]
        rating = round(max(1.0, min(5.0, 1.0 + rng.gauss(3.0, 0.8))), 1)

        rows.append(
            [
                product_id,
                name,
                cat,
                brand,
                cost,
                price,
                round(margin, 4),
                weight,
                rng.choice(colors),
                rng.choice(materials),
                rng.randint(1, 50),
                1 if rng.random() < 0.95 else 0,
                rng.randint(2, 99),
                tax_rate,
                rng.randint(0, 1),
                rng.randint(0, 1),
                round(rng.uniform(0.7, 1.3), 2),
                rng.choice([0, 12, 24, 36]),
                rng.randint(20, 199),
                rng.randint(2018, 2025),
                rng.randint(1, 9),
                1 if rng.random() < 0.10 else 0,
                rating,
                rng.choices(statuses, weights=[0.80, 0.15, 0.05])[0],
            ]
        )
        meta.append((cat, price, tax_rate, weight))

    _write_csv(out_dir / "products.csv", header, rows)
    return meta


def _generate_promotions(
    rng: random.Random,
    n_promotions: int,
    start_date: datetime,
    end_date: datetime,
    out_dir: Path,
) -> list[tuple[float, float]]:
    header = [
        "promo_id",
        "promo_name",
        "discount_pct",
        "discount_fixed",
        "promo_type",
        "is_active",
        "min_spend",
        "channel",
        "budget",
        "start_date",
        "end_date",
        "target_audience",
        "max_discount_cap",
        "is_stackable",
        "redemption_rate",
        "code_required",
        "promo_uplift_factor",
    ]
    promo_types = ["Percentage", "Fixed Amount", "BOGO", "Free Shipping"]
    segments = ["VIP", "New Customer", "Holiday", "Weekend", "Flash"]
    max_offset = min(900, max(1, (end_date - start_date).days))

    rows: list[list[object]] = [
        [
            0,
            "No Promotion",
            0.0,
            0.0,
            "None",
            1,
            0,
            "All",
            0.0,
            start_date.strftime("%Y-%m-%d"),
            end_date.strftime("%Y-%m-%d"),
            "All",
            0.0,
            0,
            0.0,
            0,
            1.0,
        ]
    ]
    meta: list[tuple[float, float]] = [(0.0, 0.0)]

    for promo_id in range(1, n_promotions + 1):
        ptype = rng.choice(promo_types)
        p_start = start_date + timedelta(days=rng.randint(0, max_offset))
        p_end = min(p_start + timedelta(days=rng.randint(15, 120)), end_date)
        disc_pct = round(rng.uniform(0.10, 0.45), 4) if ptype == "Percentage" else 0.0
        disc_fixed = round(rng.uniform(5, 50), 2) if ptype == "Fixed Amount" else 0.0
        template = rng.choice(PROMO_TEMPLATES[ptype])
        segment = rng.choice(segments)
        year = rng.choice([2023, 2024, 2025, 2026])
        if ptype == "Percentage":
            name = f"{segment} {template} {int(disc_pct * 100)}% ({year})"
        elif ptype == "Fixed Amount":
            name = f"{segment} {template} ${int(disc_fixed)} ({year})"
        else:
            name = f"{segment} {template} ({year})"

        rows.append(
            [
                promo_id,
                name[:150],
                disc_pct,
                disc_fixed,
                ptype,
                1 if p_end >= end_date else 0,
                rng.choice([0, 25, 50, 100]),
                rng.choice(["Online", "In-Store", "All"]),
                round(rng.uniform(1000, 50000), 2),
                p_start.strftime("%Y-%m-%d"),
                p_end.strftime("%Y-%m-%d"),
                rng.choice(["All", "Loyal", "New"]),
                round(rng.uniform(10, 100), 2),
                rng.randint(0, 1),
                round(rng.uniform(0.01, 0.30), 3),
                rng.randint(0, 1),
                round(rng.uniform(1.0, 2.0), 3),
            ]
        )
        meta.append((disc_pct, disc_fixed))

    _write_csv(out_dir / "promotions.csv", header, rows)
    return meta


def _generate_customers(
    rng: random.Random,
    n_customers: int,
    start_date: datetime,
    out_dir: Path,
) -> list[float]:
    header = [
        "customer_id",
        "full_name",
        "email_address",
        "age",
        "gender",
        "city",
        "loyalty_tier",
        "loyalty_points",
        "is_active",
        "preferred_language",
        "total_spend",
        "registration_date",
        "annual_income",
        "income_bracket",
        "education_level",
        "marital_status",
        "children_count",
        "loyalty_segment",
        "satisfaction_score",
        "days_since_last_purchase",
        "has_subscription",
        "preferred_contact_method",
        "spend_multiplier",
    ]
    tiers = ["Bronze", "Silver", "Gold", "Platinum"]
    rows: list[list[object]] = []
    multipliers: list[float] = []
    name_tracker: dict[str, int] = {}

    for customer_id in range(1, n_customers + 1):
        gender = rng.choice(["Male", "Female"])
        first_n = rng.choice(FIRST_NAMES_MALE if gender == "Male" else FIRST_NAMES_FEMALE)
        last_n = rng.choice(LAST_NAMES)
        fullname = f"{first_n} {last_n}"
        clean_first = re.sub(r"[^a-zA-Z0-9]", "", first_n).lower()
        clean_last = re.sub(r"[^a-zA-Z0-9]", "", last_n).lower()
        count = name_tracker.get(fullname, 0)
        name_tracker[fullname] = count + 1
        suffix = f"{count}" if count > 0 else ""
        email = f"{clean_first}.{clean_last}{suffix}@example.com"

        reg_date = (start_date + timedelta(days=rng.randint(0, 999))).strftime("%Y-%m-%d")
        spend_mult = round(rng.uniform(0.5, 2.5), 3)
        multipliers.append(spend_mult)
        rows.append(
            [
                customer_id,
                fullname,
                email,
                rng.randint(18, 75),
                gender,
                rng.choice(ALL_CITIES),
                rng.choices(tiers, weights=[0.50, 0.30, 0.15, 0.05])[0],
                rng.randint(0, 999),
                1 if rng.random() < 0.90 else 0,
                rng.choice(["en", "de", "fr"]),
                round(rng.uniform(10, 5000), 2),
                reg_date,
                round(rng.uniform(20000, 150000), 2),
                rng.choice(["Low", "Medium", "High"]),
                rng.choice(EDUCATION),
                rng.choice(MARITAL),
                rng.randint(0, 4),
                rng.choice(tiers),
                round(rng.uniform(1.0, 5.0), 1),
                rng.randint(-1, 364),
                rng.randint(0, 1),
                rng.choice(CONTACT_PREF),
                spend_mult,
            ]
        )

    _write_csv(out_dir / "customers.csv", header, rows)
    return multipliers


def _generate_dates(
    start_date: datetime,
    end_date: datetime,
    out_dir: Path,
) -> list[tuple[int, int]]:
    header = [
        "date_key",
        "full_date",
        "year",
        "quarter_number",
        "quarter_name",
        "month_number",
        "month_name",
        "weekday_number",
        "weekday_name",
        "is_weekend",
        "year_month",
        "year_month_number",
        "year_quarter",
        "year_quarter_number",
        "year_week",
        "year_week_number",
        "is_holiday",
    ]
    rows: list[list[object]] = []
    meta: list[tuple[int, int]] = []
    current = start_date
    while current <= end_date:
        quarter = (current.month - 1) // 3 + 1
        weekday = current.weekday() + 1
        iso_week = current.isocalendar().week
        date_key = int(current.strftime("%Y%m%d"))
        rows.append(
            [
                date_key,
                current.strftime("%Y-%m-%d"),
                current.year,
                quarter,
                f"Q{quarter}",
                current.month,
                current.strftime("%B"),
                weekday,
                current.strftime("%A"),
                1 if weekday >= 6 else 0,
                current.strftime("%Y-%m"),
                current.year * 100 + current.month,
                f"{current.year}-Q{quarter}",
                current.year * 10 + quarter,
                current.strftime("%Y-W%W"),
                current.year * 100 + iso_week,
                1 if current.month in (12, 1) else 0,
            ]
        )
        meta.append((date_key, current.month))
        current += timedelta(days=1)

    _write_csv(out_dir / "dates.csv", header, rows)
    return meta


def _sample_hour(rng: random.Random, channel: str, store_type: str) -> int:
    online_w = [1, 1, 1, 1, 1, 1, 2, 3, 4, 5, 5, 5, 5, 5, 6, 7, 8, 9, 9, 7, 5, 3, 2, 1]
    mobile_w = [1, 1, 1, 1, 2, 3, 5, 6, 7, 8, 8, 7, 7, 6, 6, 5, 4, 3, 2, 2, 1, 1, 1, 1]
    if channel == "Online":
        return rng.choices(range(24), weights=online_w)[0]
    if channel == "Mobile App":
        return rng.choices(range(24), weights=mobile_w)[0]
    if channel == "Phone Order":
        return rng.randint(9, 20)
    if store_type in ("Convenience", "Hypermarket"):
        return rng.randint(6, 22)
    return rng.randint(8, 20)


def _generate_sales(
    rng: random.Random,
    n_sales: int,
    dates_meta: list[tuple[int, int]],
    products_meta: list[tuple[str, float, float, float]],
    customer_mults: list[float],
    store_types: list[str],
    promos_meta: list[tuple[float, float]],
    out_dir: Path,
) -> None:
    n_products = len(products_meta)
    n_customers = len(customer_mults)
    n_stores = len(store_types)
    n_promos = len(promos_meta) - 1
    n_dates = len(dates_meta)

    sales_path = out_dir / "sales.csv"
    with sales_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(SALES_COLUMNS)

        for sales_id in range(1, n_sales + 1):
            day_idx = int((sales_id - 1) * n_dates / n_sales)
            date_key, month = dates_meta[day_idx]
            product_id = rng.randint(1, n_products)
            customer_id = rng.randint(1, n_customers)
            store_id = rng.randint(1, n_stores)
            promo_id = rng.randint(1, n_promos) if (n_promos > 0 and rng.random() < 0.30) else 0

            cat, unit_price, tax_rate, weight = products_meta[product_id - 1]
            disc_pct, disc_fixed = promos_meta[promo_id]
            seasonal = SEASONALITY[cat][month - 1]
            cust_mult = customer_mults[customer_id - 1]
            lam = max(0.5, 1.5 * seasonal * cust_mult * (1.0 + disc_pct * 2.0))
            qty = max(1, int(round(-math.log(max(1e-9, 1.0 - rng.random())) * lam)) + 1)

            gross = round(qty * unit_price, 2)
            disc_amount = round(min(gross, gross * disc_pct + qty * disc_fixed), 2)
            discount_applied = 1 if disc_amount > 0.0 else 0
            net_before_tax = gross - disc_amount
            tax_amount = round(net_before_tax * tax_rate, 2)
            net_amount = round(net_before_tax + tax_amount, 2)

            channel = rng.choices(CHANNELS, weights=CHANNEL_WEIGHTS)[0]
            payment = rng.choice(PAYMENT)
            is_online = channel in ("Online", "Mobile App")
            delivery_days = min(10, rng.randint(1, 7)) if is_online else 0

            base_ret = 0.06 if channel == "Online" else (0.05 if channel == "Mobile App" else 0.015)
            deliv_pen = 0.05 if delivery_days > 5 else 0.0
            disc_pen = 0.04 if disc_pct > 0.25 else 0.0
            ret_prob = min(0.25, base_ret + deliv_pen + disc_pen)
            is_return = 1 if rng.random() < ret_prob else 0

            ship_cost = round(weight * qty * 0.5, 2) if (is_online and is_return == 0) else 0.0
            return_reason = rng.choice(RETURN_REASONS) if is_return == 1 else "No return"
            if is_return == 1:
                gross = -gross
                net_amount = -net_amount
                disc_amount = -disc_amount
                tax_amount = -tax_amount

            hour = _sample_hour(rng, channel, store_types[store_id - 1])
            writer.writerow(
                [
                    sales_id,
                    date_key,
                    product_id,
                    customer_id,
                    store_id,
                    promo_id,
                    qty,
                    f"{unit_price:.2f}",
                    f"{tax_rate:.2f}",
                    f"{net_amount:.2f}",
                    payment,
                    channel,
                    f"{gross:.2f}",
                    f"{disc_amount:.2f}",
                    f"{tax_amount:.2f}",
                    f"{ship_cost:.2f}",
                    is_return,
                    f"{weight * qty:.2f}",
                    discount_applied,
                    return_reason,
                    delivery_days,
                    hour,
                ]
            )


def generate_retail_dataset(
    output_dir: str | Path | None = None,
    *,
    n_sales: int = DEFAULT_N_SALES,
    n_customers: int = DEFAULT_N_CUSTOMERS,
    n_products: int = DEFAULT_N_PRODUCTS,
    n_stores: int = DEFAULT_N_STORES,
    n_promotions: int = DEFAULT_N_PROMOTIONS,
    seed: int = DEFAULT_RANDOM_SEED,
    start_date: datetime = DEFAULT_START_DATE,
    end_date: datetime | None = None,
) -> Path:
    """Generate the full 6-file synthetic retail dataset and return the output directory."""
    resolved_end_date = (
        end_date
        if end_date is not None
        else datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    )
    if resolved_end_date < start_date:
        raise ValueError(f"end_date ({resolved_end_date}) must be >= start_date ({start_date})")

    rng = random.Random(seed)
    out_dir = resolve_output_dir(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    store_types = _generate_stores(rng, n_stores, out_dir)
    products_meta = _generate_products(rng, n_products, out_dir)
    promos_meta = _generate_promotions(rng, n_promotions, start_date, resolved_end_date, out_dir)
    customer_mults = _generate_customers(rng, n_customers, start_date, out_dir)
    dates_meta = _generate_dates(start_date, resolved_end_date, out_dir)
    _generate_sales(
        rng=rng,
        n_sales=n_sales,
        dates_meta=dates_meta,
        products_meta=products_meta,
        customer_mults=customer_mults,
        store_types=store_types,
        promos_meta=promos_meta,
        out_dir=out_dir,
    )
    return out_dir


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate synthetic retail CSV files.")
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--sales-rows", type=int, default=DEFAULT_N_SALES)
    parser.add_argument("--customers", type=int, default=DEFAULT_N_CUSTOMERS)
    parser.add_argument("--products", type=int, default=DEFAULT_N_PRODUCTS)
    parser.add_argument("--stores", type=int, default=DEFAULT_N_STORES)
    parser.add_argument("--promotions", type=int, default=DEFAULT_N_PROMOTIONS)
    parser.add_argument("--seed", type=int, default=DEFAULT_RANDOM_SEED)
    parser.add_argument(
        "--end-date",
        type=lambda s: datetime.strptime(s, "%Y-%m-%d"),
        default=None,
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    out_dir = generate_retail_dataset(
        output_dir=args.output_dir,
        n_sales=args.sales_rows,
        n_customers=args.customers,
        n_products=args.products,
        n_stores=args.stores,
        n_promotions=args.promotions,
        seed=args.seed,
        end_date=args.end_date,
    )
    print(f"Generated 6 CSV files in {out_dir}")


if __name__ == "__main__":
    main()
