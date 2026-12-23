"""
Travel Go — Cloud-Based Travel Booking Platform
Single-file Flask Backend with Amazon DynamoDB, Amazon SNS, and Persistent Local Demo Mode.

Security Architecture:
- Never hardcodes AWS access keys or secret keys.
- Uses Boto3's default credential provider chain (IAM Role / EC2 Instance Profile in AWS).
- Reads only non-secret configuration (region, table names, SNS topic ARN, mode) from env vars.
- Clearly separates AWS DynamoDB/SNS production mode from persistent Local Demo Mode.
"""

from __future__ import annotations

import json
import logging
import os
import random
import re
import secrets
import string
import tempfile
import threading
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Environment & Logging Configuration
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
DEMO_DATA_PATH = INSTANCE_DIR / "demo_data.json"

load_dotenv(BASE_DIR / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("travel_go")

# Non-secret configuration loaded from environment variables
APP_MODE_REQUESTED = os.getenv("APP_MODE", "demo").strip().lower()
AWS_REGION = os.getenv("AWS_REGION", "us-east-1").strip()
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()

TABLE_CONFIG = {
    "users": os.getenv("DYNAMODB_USERS_TABLE", "TravelGo_Users").strip(),
    "listings": os.getenv("DYNAMODB_LISTINGS_TABLE", "TravelGo_Listings").strip(),
    "bookings": os.getenv("DYNAMODB_BOOKINGS_TABLE", "TravelGo_Bookings").strip(),
    "reviews": os.getenv("DYNAMODB_REVIEWS_TABLE", "TravelGo_Reviews").strip(),
    "notifications": os.getenv(
        "DYNAMODB_NOTIFICATIONS_TABLE", "TravelGo_Notifications"
    ).strip(),
}

# Domain constants (Travel Go)
VALID_CATEGORIES = ("flight", "hotel", "package")
VALID_BOOKING_STATUSES = ("confirmed", "checked_in", "completed", "cancelled")
VALID_CURRENCIES = {
    "USD": {"symbol": "$", "rate": 1.0, "label": "USD ($)"},
    "EUR": {"symbol": "€", "rate": 0.92, "label": "EUR (€)"},
    "GBP": {"symbol": "£", "rate": 0.79, "label": "GBP (£)"},
    "INR": {"symbol": "₹", "rate": 83.5, "label": "INR (₹)"},
}

TIER_OPTIONS: Dict[str, List[Dict[str, Any]]] = {
    "flight": [
        {"name": "Economy", "multiplier": 1.0, "perk": "Carry-on bag + standard seat"},
        {
            "name": "Premium Economy",
            "multiplier": 1.35,
            "perk": "Extra legroom + priority boarding",
        },
        {
            "name": "Business Class",
            "multiplier": 2.1,
            "perk": "Lie-flat seat + lounge + 2 checked bags",
        },
    ],
    "hotel": [
        {"name": "Standard Room", "multiplier": 1.0, "perk": "Queen/Twin bed + Wi-Fi"},
        {
            "name": "Deluxe View",
            "multiplier": 1.35,
            "perk": "Panoramic balcony + daily breakfast",
        },
        {
            "name": "Executive Suite",
            "multiplier": 1.85,
            "perk": "Private living area + airport transfer",
        },
    ],
    "package": [
        {"name": "Essential", "multiplier": 1.0, "perk": "4★ stays + guided city tours"},
        {
            "name": "Signature",
            "multiplier": 1.28,
            "perk": "5★ stays + dining credits + excursions",
        },
        {
            "name": "VIP Private",
            "multiplier": 1.7,
            "perk": "Private chauffeur + concierge + upgrades",
        },
    ],
}

PROMO_CODES = {
    "TRAVEL10": {
        "type": "percent",
        "value": 10,
        "max_discount": 150.0,
        "min_spend": 100.0,
        "description": "10% off (up to $150)",
    },
    "GOFIRST": {
        "type": "flat",
        "value": 50.0,
        "max_discount": 50.0,
        "min_spend": 300.0,
        "description": "$50 off bookings of $300+",
    },
    "CLOUD15": {
        "type": "percent",
        "value": 15,
        "max_discount": 250.0,
        "min_spend": 400.0,
        "description": "15% off cloud special (up to $250)",
    },
}

TAX_RATE = 0.12
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# ---------------------------------------------------------------------------
# Helpers & Seed Data Generator
# ---------------------------------------------------------------------------


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def generate_pnr() -> str:
    chars = string.ascii_uppercase + string.digits
    return "".join(random.choices(chars, k=6))


def generate_booking_id() -> str:
    year = datetime.now(timezone.utc).year
    suffix = "".join(random.choices(string.ascii_uppercase + string.digits, k=5))
    return f"TG-{year}-{suffix}"


def _future_date(days: int) -> str:
    return (date.today() + timedelta(days=days)).isoformat()


def sanitize_float(val: Any, default: float = 0.0) -> float:
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def sanitize_int(val: Any, default: int = 0) -> int:
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return default


def parse_iso_date(value: Optional[str]) -> Optional[date]:
    if not value or not DATE_RE.match(value.strip()):
        return None
    try:
        return datetime.strptime(value.strip(), "%Y-%m-%d").date()
    except ValueError:
        return None


def decimal_to_native(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimal values into JSON-serializable int/float."""
    if isinstance(obj, list):
        return [decimal_to_native(i) for i in obj]
    if isinstance(obj, dict):
        return {k: decimal_to_native(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def native_to_dynamodb(obj: Any) -> Any:
    """Recursively convert Python floats into Decimal for DynamoDB persistence."""
    if isinstance(obj, list):
        return [native_to_dynamodb(i) for i in obj]
    if isinstance(obj, dict):
        return {k: native_to_dynamodb(v) for k, v in obj.items()}
    if isinstance(obj, float):
        return Decimal(str(round(obj, 2)))
    return obj


def public_user_dict(user: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not user:
        return None
    return {
        "user_id": user["user_id"],
        "full_name": user.get("full_name", ""),
        "email": user.get("email", ""),
        "phone": user.get("phone", ""),
        "role": user.get("role", "traveler"),
        "preferred_currency": user.get("preferred_currency", "USD"),
        "sns_opt_in": bool(user.get("sns_opt_in", True)),
        "saved_listings": list(user.get("saved_listings", [])),
        "created_at": user.get("created_at", ""),
    }


def calculate_fare(
    listing: Dict[str, Any],
    guests: int,
    tier_name: str,
    check_in_str: str,
    check_out_str: Optional[str] = None,
    promo_code: Optional[str] = None,
) -> Dict[str, Any]:
    """Server-side fare quote calculation for Flights, Hotels, and Packages."""
    category = listing["category"]
    unit_price = sanitize_float(listing.get("price"), 0.0)
    guests = max(1, min(20, sanitize_int(guests, 1)))

    tiers = TIER_OPTIONS.get(category, TIER_OPTIONS["package"])
    matched_tier = next(
        (t for t in tiers if t["name"].lower() == (tier_name or "").strip().lower()),
        tiers[0],
    )
    multiplier = float(matched_tier["multiplier"])

    nights = 1
    if category == "hotel":
        ci = parse_iso_date(check_in_str)
        co = parse_iso_date(check_out_str) if check_out_str else None
        if ci and co and co > ci:
            nights = min(30, (co - ci).days)
        else:
            nights = 2
        rooms_needed = max(1, (guests + 1) // 2)
        base_amount = round(unit_price * multiplier * nights * rooms_needed, 2)
        billing_unit_label = f"{nights} night(s) × {rooms_needed} room(s)"
        inventory_units_needed = rooms_needed
    else:
        base_amount = round(unit_price * multiplier * guests, 2)
        billing_unit_label = f"{guests} traveler(s)"
        inventory_units_needed = guests

    tax_amount = round(base_amount * TAX_RATE, 2)
    subtotal_before_discount = base_amount + tax_amount

    discount_amount = 0.0
    applied_promo = ""
    promo_message = ""
    code = (promo_code or "").strip().upper()
    if code:
        rule = PROMO_CODES.get(code)
        if not rule:
            promo_message = f"Promo code '{code}' is not valid."
        elif base_amount < rule["min_spend"]:
            promo_message = (
                f"Code '{code}' requires a minimum base fare of ${rule['min_spend']:.0f}."
            )
        else:
            if rule["type"] == "percent":
                discount_amount = round(
                    min(base_amount * (rule["value"] / 100.0), rule["max_discount"]), 2
                )
            else:
                discount_amount = round(min(rule["value"], rule["max_discount"]), 2)
            applied_promo = code
            promo_message = f"Applied {code}: {rule['description']}"

    total_amount = round(max(0.0, subtotal_before_discount - discount_amount), 2)

    return {
        "category": category,
        "unit_price": round(unit_price, 2),
        "tier": matched_tier["name"],
        "tier_multiplier": multiplier,
        "tier_perk": matched_tier["perk"],
        "guests": guests,
        "nights": nights,
        "billing_unit_label": billing_unit_label,
        "inventory_units_needed": inventory_units_needed,
        "base_amount": base_amount,
        "tax_rate_percent": int(TAX_RATE * 100),
        "tax_amount": tax_amount,
        "promo_code": applied_promo,
        "promo_message": promo_message,
        "discount_amount": discount_amount,
        "total_amount": total_amount,
        "currency": "USD",
    }


def build_seed_data() -> Dict[str, Any]:
    """Generate realistic initial Travel Go dataset for Local Demo Mode or AWS bootstrapping."""
    now = utc_now_iso()
    traveler_id = "usr-traveler-demo"
    admin_id = "usr-admin-demo"

    users = {
        traveler_id: {
            "user_id": traveler_id,
            "full_name": "Aarav Mehta",
            "email": "traveler@travelgo.demo",
            "password_hash": generate_password_hash("TravelGo123!"),
            "phone": "+1-415-555-0194",
            "role": "traveler",
            "preferred_currency": "USD",
            "sns_opt_in": True,
            "saved_listings": ["HTL-201", "PKG-301"],
            "created_at": now,
        },
        admin_id: {
            "user_id": admin_id,
            "full_name": "Maya Lin",
            "email": "admin@travelgo.demo",
            "password_hash": generate_password_hash("AdminGo123!"),
            "phone": "+1-415-555-0101",
            "role": "admin",
            "preferred_currency": "USD",
            "sns_opt_in": True,
            "saved_listings": [],
            "created_at": now,
        },
    }

    listings_list = [
        # ---- FLIGHTS ----
        {
            "listing_id": "FLT-101",
            "category": "flight",
            "title": "New York (JFK) → Tokyo Haneda (HND)",
            "provider": "SkyHorizon Airlines · SH 702",
            "origin": "New York (JFK)",
            "destination": "Tokyo",
            "country": "Japan",
            "image": "/static/images/dest-flight.jpg",
            "description": "Direct overnight wide-body Dreamliner service with curated Japanese-Western dining, quiet cabin lighting, high-speed Wi-Fi, and seamless Haneda Terminal 3 arrival.",
            "price": 680.0,
            "duration": "14h 10m · Nonstop",
            "rating": 4.9,
            "review_count": 2,
            "available_units": 38,
            "total_units": 48,
            "departure_date": _future_date(14),
            "return_date": _future_date(21),
            "highlights": [
                "Boeing 787-9 Dreamliner",
                "Departs 11:40 AM EST · Arrives 03:50 PM JST (+1)",
                "Complimentary 1 checked bag (23 kg)",
                "Onboard Wi-Fi & 4K seatback cinema",
            ],
            "amenities": ["Nonstop", "In-Flight Wi-Fi", "Hot Meals", "Checked Bag", "USB-C Power"],
            "cancellation_policy": "Free date change up to 24 hours before departure; 90% refund on cancellations > 72 hours out.",
            "featured": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "listing_id": "FLT-102",
            "category": "flight",
            "title": "London (LHR) → Paris (CDG) Express",
            "provider": "AeroPulse Europe · AP 214",
            "origin": "London (LHR)",
            "destination": "Paris",
            "country": "France",
            "image": "/static/images/dest-paris.svg",
            "description": "Fast morning cross-Channel hop ideal for business travelers and weekend escapes, featuring priority Terminal 2 gates and express mobile boarding.",
            "price": 145.0,
            "duration": "1h 15m · Nonstop",
            "rating": 4.6,
            "review_count": 0,
            "available_units": 62,
            "total_units": 80,
            "departure_date": _future_date(7),
            "return_date": _future_date(10),
            "highlights": [
                "Airbus A320neo quiet cabin",
                "Departs 08:25 AM GMT · Arrives 10:40 AM CET",
                "Fast-track boarding option",
                "Complimentary artisan coffee & pastry",
            ],
            "amenities": ["Nonstop", "Mobile Boarding", "Snacks", "USB Power"],
            "cancellation_policy": "Flexible voucher credit up to 12 hours prior to departure.",
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
        {
            "listing_id": "FLT-103",
            "category": "flight",
            "title": "Singapore (SIN) → Bali Denpasar (DPS)",
            "provider": "Meridian Air · MA 408",
            "origin": "Singapore (SIN)",
            "destination": "Bali",
            "country": "Indonesia",
            "image": "/static/images/dest-bali.jpg",
            "description": "Island getaway direct flight with generous surfboard/luggage allowance, tropical welcome beverage, and smooth daytime arrival straight into Bali resort hour.",
            "price": 210.0,
            "duration": "2h 45m · Nonstop",
            "rating": 4.7,
            "review_count": 0,
            "available_units": 44,
            "total_units": 60,
            "departure_date": _future_date(10),
            "return_date": _future_date(17),
            "highlights": [
                "Daily daytime departure",
                "Free 20 kg sports & beach baggage",
                "Seat selection included on check-in",
                "Digital customs pre-clearance guide",
            ],
            "amenities": ["Nonstop", "Checked Bag", "Hot Meals", "Entertainment"],
            "cancellation_policy": "Full refund up to 48 hours before scheduled takeoff.",
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
        {
            "listing_id": "FLT-104",
            "category": "flight",
            "title": "Mumbai (BOM) → Dubai (DXB) Morning Jet",
            "provider": "Crescent Sky · CS 510",
            "origin": "Mumbai (BOM)",
            "destination": "Dubai",
            "country": "UAE",
            "image": "/static/images/dest-dubai.svg",
            "description": "Swift Arabian Sea connection aboard next-generation twin-aisle comfort with express DXB e-gate tips and optional chauffeur pickup add-ons.",
            "price": 240.0,
            "duration": "3h 20m · Nonstop",
            "rating": 4.8,
            "review_count": 0,
            "available_units": 29,
            "total_units": 45,
            "departure_date": _future_date(5),
            "return_date": _future_date(9),
            "highlights": [
                "Departs 09:05 AM IST · Arrives 10:55 AM GST",
                "30 kg checked luggage allowance",
                "Regional gourmet meal service",
                "Instant SMS/SNS gate alerts",
            ],
            "amenities": ["Nonstop", "Checked Bag", "Hot Meals", "In-Flight Wi-Fi"],
            "cancellation_policy": "Free rescheduling once within 6 months; cancellation fee $35.",
            "featured": True,
            "created_at": now,
            "updated_at": now,
        },
        # ---- HOTELS ----
        {
            "listing_id": "HTL-201",
            "category": "hotel",
            "title": "Caldera Azure Cliff Suites",
            "provider": "Aegean Sanctuary Collection",
            "origin": "Oia Cliffside",
            "destination": "Santorini",
            "country": "Greece",
            "image": "/static/images/dest-santorini.jpg",
            "description": "Whitewashed Cycladic suites sculpted above the Aegean caldera with heated infinity plunge pools, candlelit rooftop dining, and uninterrupted sunset panoramas.",
            "price": 340.0,
            "duration": "Per night · Free breakfast",
            "rating": 4.9,
            "review_count": 1,
            "available_units": 12,
            "total_units": 18,
            "departure_date": _future_date(3),
            "return_date": _future_date(180),
            "highlights": [
                "Heated private plunge pool",
                "Daily Mediterranean terrace breakfast",
                "Private airport shuttle available",
                "Adults-preferred tranquil sunset deck",
            ],
            "amenities": ["Infinity Pool", "Sea View", "Free Breakfast", "Spa", "Free Wi-Fi", "Airport Shuttle"],
            "cancellation_policy": "Free cancellation up to 5 days prior to check-in.",
            "featured": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "listing_id": "HTL-202",
            "category": "hotel",
            "title": "Emerald Canopy Ubud Resort & Spa",
            "provider": "Verdant Retreats",
            "origin": "Ubud Highlands",
            "destination": "Bali",
            "country": "Indonesia",
            "image": "/static/images/dest-bali.jpg",
            "description": "Open-air teak villas suspended above terraced emerald rice paddies with morning sunrise yoga, Balinese healing spa pavilions, and farm-to-table organic dining.",
            "price": 195.0,
            "duration": "Per night · Wellness stay",
            "rating": 4.8,
            "review_count": 0,
            "available_units": 15,
            "total_units": 22,
            "departure_date": _future_date(1),
            "return_date": _future_date(240),
            "highlights": [
                "Infinity pool overlooking rice terraces",
                "Complimentary daily yoga & sound bath",
                "Organic breakfast served floating or in-villa",
                "Guided bike tour through local villages",
            ],
            "amenities": ["Infinity Pool", "Spa", "Yoga Pavilion", "Free Breakfast", "Free Wi-Fi"],
            "cancellation_policy": "Free cancellation up to 72 hours before check-in.",
            "featured": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "listing_id": "HTL-203",
            "category": "hotel",
            "title": "Lumen Seine Boutique Hotel",
            "provider": "Maison Rive Gauche",
            "origin": "7th Arrondissement",
            "destination": "Paris",
            "country": "France",
            "image": "/static/images/dest-paris.svg",
            "description": "Refined Parisian townhouse hotel steps from the Seine bridges with tall French balconies, espresso bar salon, velvet-appointed suites, and curated museum passes.",
            "price": 275.0,
            "duration": "Per night · Central Paris",
            "rating": 4.7,
            "review_count": 0,
            "available_units": 19,
            "total_units": 26,
            "departure_date": _future_date(2),
            "return_date": _future_date(210),
            "highlights": [
                "8-minute walk to Eiffel Tower gardens",
                "Artisan bakery breakfast & wine hour",
                "24/7 multilingual concierge desk",
                "Soundproofed marble bathrooms",
            ],
            "amenities": ["Free Wi-Fi", "Concierge", "Free Breakfast", "City View", "Room Service"],
            "cancellation_policy": "Free cancellation up to 48 hours before check-in.",
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
        {
            "listing_id": "HTL-204",
            "category": "hotel",
            "title": "AlpenGlow Lakefront Chalet Hotel",
            "provider": "Nordic & Alpine Lodges",
            "origin": "Lake Brienz Shore",
            "destination": "Interlaken",
            "country": "Switzerland",
            "image": "/static/images/dest-swiss.jpg",
            "description": "Timber-and-glass alpine sanctuary perched along turquoise glacial waters offering panoramic thermal saunas, scenic rail pass assistance, and roaring hearth lounges.",
            "price": 320.0,
            "duration": "Per night · Lake & Alps view",
            "rating": 4.9,
            "review_count": 0,
            "available_units": 9,
            "total_units": 14,
            "departure_date": _future_date(4),
            "return_date": _future_date(180),
            "highlights": [
                "Direct lakefront deck & cedar sauna",
                "Swiss Half-Fare transit desk on-site",
                "Evening fondue & alpine wine tasting",
                "Heated gear room for hikers & skiers",
            ],
            "amenities": ["Lake View", "Thermal Spa", "Free Breakfast", "Free Wi-Fi", "Fireplace Lounge"],
            "cancellation_policy": "Free cancellation up to 7 days before arrival.",
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
        # ---- HOLIDAY PACKAGES ----
        {
            "listing_id": "PKG-301",
            "category": "package",
            "title": "Japan Cherry Blossom & Kyoto Heritage Tour",
            "provider": "Travel Go Curated Expeditions",
            "origin": "Tokyo · Kyoto · Osaka",
            "destination": "Tokyo & Kyoto",
            "country": "Japan",
            "image": "/static/images/dest-tokyo.jpg",
            "description": "A seamless 7-day cultural journey pairing neon-lit Tokyo evenings, Shinkansen bullet trains, quiet Kyoto pagoda walks, tea ceremony hosting, and private food markets.",
            "price": 1490.0,
            "duration": "7 Days / 6 Nights",
            "rating": 4.9,
            "review_count": 1,
            "available_units": 16,
            "total_units": 20,
            "departure_date": _future_date(28),
            "return_date": _future_date(35),
            "highlights": [
                "7-day JR Shinkansen pass included",
                "Boutique ryokan night with private onsen",
                "Guided Arashiyama & Fushimi Inari sunrise walk",
                "Curated Tokyo street-food & Shibuya tour",
            ],
            "amenities": ["Roundtrip Transfers", "Boutique Hotels", "Bullet Train Pass", "Local Guide", "Daily Breakfast"],
            "cancellation_policy": "Full refund up to 14 days before departure; 50% refund 7–13 days out.",
            "featured": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "listing_id": "PKG-302",
            "category": "package",
            "title": "Swiss Alps Glacier Express Escape",
            "provider": "Travel Go Curated Expeditions",
            "origin": "Zurich · Interlaken · Zermatt",
            "destination": "Interlaken",
            "country": "Switzerland",
            "image": "/static/images/dest-swiss.jpg",
            "description": "Traverse snow-draped peaks and mirrored alpine lakes on Europe's iconic panoramic trains with 4-star chalet stays, lake cruises, and Jungfraujoch summit tickets.",
            "price": 1650.0,
            "duration": "6 Days / 5 Nights",
            "rating": 4.9,
            "review_count": 0,
            "available_units": 11,
            "total_units": 16,
            "departure_date": _future_date(21),
            "return_date": _future_date(27),
            "highlights": [
                "First-class scenic Glacier Express route",
                "Jungfraujoch Top of Europe cable car pass",
                "Lake Brienz & Thun sunset cruise",
                "Handpicked lakefront alpine chalets",
            ],
            "amenities": ["Scenic Rail Pass", "4-Star Chalets", "Daily Breakfast", "Summit Tickets", "24/7 Support"],
            "cancellation_policy": "Free cancellation up to 14 days before trip start.",
            "featured": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "listing_id": "PKG-303",
            "category": "package",
            "title": "Dubai Skyline & Arabian Desert Luxe",
            "provider": "Desert Star Holidays",
            "origin": "Dubai Marina & Red Dunes",
            "destination": "Dubai",
            "country": "UAE",
            "image": "/static/images/dest-dubai.svg",
            "description": "Five unforgettable days blending architectural wonders, marina yacht cruising, VIP desert dune bashing, stargazing Bedouin feasts, and luxury hotel hospitality.",
            "price": 980.0,
            "duration": "5 Days / 4 Nights",
            "rating": 4.7,
            "review_count": 0,
            "available_units": 22,
            "total_units": 28,
            "departure_date": _future_date(16),
            "return_date": _future_date(21),
            "highlights": [
                "Sunset luxury catamaran along Dubai Marina",
                "Private 4×4 red-dune safari & desert dinner",
                "Observation deck fast-track entry tickets",
                "Return airport chauffeur transfers",
            ],
            "amenities": ["Airport Transfers", "5-Star Hotel", "Desert Safari", "Yacht Cruise", "Daily Breakfast"],
            "cancellation_policy": "Free cancellation up to 10 days before departure.",
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
        {
            "listing_id": "PKG-304",
            "category": "package",
            "title": "Amalfi & Santorini Mediterranean Sail",
            "provider": "Azure Horizon Voyages",
            "origin": "Athens · Santorini · Paros",
            "destination": "Santorini",
            "country": "Greece",
            "image": "/static/images/dest-santorini.jpg",
            "description": "Sun-soaked island hopping across whitewashed Cycladic villages with private caldera catamaran sailing, vineyard tastings, and hand-selected cliffside boutique stays.",
            "price": 1340.0,
            "duration": "6 Days / 5 Nights",
            "rating": 4.8,
            "review_count": 0,
            "available_units": 14,
            "total_units": 18,
            "departure_date": _future_date(32),
            "return_date": _future_date(38),
            "highlights": [
                "Private sunset caldera catamaran cruise",
                "Volcanic estate wine & mezze tasting",
                "High-speed island ferry transfers",
                "Cliffside boutique accommodations",
            ],
            "amenities": ["Island Ferries", "Catamaran Cruise", "Boutique Stays", "Wine Tasting", "Daily Breakfast"],
            "cancellation_policy": "Free cancellation up to 14 days prior to sail date.",
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
    ]

    listings = {item["listing_id"]: item for item in listings_list}

    bookings = {
        "TG-2026-AX91K": {
            "user_id": traveler_id,
            "booking_id": "TG-2026-AX91K",
            "pnr_code": "TGO84K",
            "listing_id": "FLT-101",
            "listing_title": "New York (JFK) → Tokyo Haneda (HND)",
            "category": "flight",
            "provider": "SkyHorizon Airlines · SH 702",
            "origin": "New York (JFK)",
            "destination": "Tokyo",
            "check_in_date": _future_date(14),
            "check_out_date": _future_date(21),
            "guests": 2,
            "tier": "Premium Economy",
            "traveler_name": "Aarav Mehta",
            "traveler_email": "traveler@travelgo.demo",
            "traveler_phone": "+1-415-555-0194",
            "special_requests": "Window seat preferred; vegetarian meal.",
            "promo_code": "TRAVEL10",
            "base_amount": 1836.0,
            "tax_amount": 220.32,
            "discount_amount": 150.0,
            "total_amount": 1906.32,
            "currency": "USD",
            "status": "confirmed",
            "payment_status": "paid",
            "created_at": now,
            "updated_at": now,
        },
        "TG-2026-HT24M": {
            "user_id": traveler_id,
            "booking_id": "TG-2026-HT24M",
            "pnr_code": "SANT29",
            "listing_id": "HTL-201",
            "listing_title": "Caldera Azure Cliff Suites",
            "category": "hotel",
            "provider": "Aegean Sanctuary Collection",
            "origin": "Oia Cliffside",
            "destination": "Santorini",
            "check_in_date": _future_date(40),
            "check_out_date": _future_date(43),
            "guests": 2,
            "tier": "Deluxe View",
            "traveler_name": "Aarav Mehta",
            "traveler_email": "traveler@travelgo.demo",
            "traveler_phone": "+1-415-555-0194",
            "special_requests": "Sunset view suite if available, anniversary setup.",
            "promo_code": "",
            "base_amount": 1377.0,
            "tax_amount": 165.24,
            "discount_amount": 0.0,
            "total_amount": 1542.24,
            "currency": "USD",
            "status": "confirmed",
            "payment_status": "paid",
            "created_at": now,
            "updated_at": now,
        },
    }

    reviews = [
        {
            "listing_id": "FLT-101",
            "review_id": "rev-101-a",
            "user_id": traveler_id,
            "user_name": "Aarav Mehta",
            "booking_id": "TG-2026-AX91K",
            "rating": 5,
            "title": "Effortless overnight hop to Tokyo",
            "comment": "Cabin lighting made jet lag vanish and boarding notifications arrived instantaneously through Travel Go.",
            "created_at": now,
        },
        {
            "listing_id": "FLT-101",
            "review_id": "rev-101-b",
            "user_id": "usr-sample-1",
            "user_name": "Elena Rostova",
            "booking_id": "",
            "rating": 5,
            "title": "Best wide-body legroom on this route",
            "comment": "Great crew, warm ramen mid-flight, and smooth Haneda immigration arrival.",
            "created_at": now,
        },
        {
            "listing_id": "HTL-201",
            "review_id": "rev-201-a",
            "user_id": "usr-sample-2",
            "user_name": "Daniel Park",
            "booking_id": "",
            "rating": 5,
            "title": "Unforgettable Oia sunset views",
            "comment": "The heated plunge pool overlooks the entire caldera. Breakfast on the terrace felt like a postcard.",
            "created_at": now,
        },
        {
            "listing_id": "PKG-301",
            "review_id": "rev-301-a",
            "user_id": "usr-sample-3",
            "user_name": "Priya Nair",
            "booking_id": "",
            "rating": 5,
            "title": "Every detail was thoughtfully timed",
            "comment": "Sunrise at Fushimi Inari before the crowds and the Kyoto ryokan stay were pure magic.",
            "created_at": now,
        },
    ]

    notifications = [
        {
            "user_id": traveler_id,
            "notification_id": f"{now}-001",
            "event_type": "account_welcome",
            "subject": "Welcome to Travel Go Cloud Booking",
            "message": "Your Travel Go account is ready! Instant flight, hotel, and package alerts are enabled via Amazon SNS notification workflow.",
            "booking_id": "",
            "channel": "local_sns_simulation",
            "sns_message_id": "sim-sns-welcome-001",
            "status": "simulated",
            "read": True,
            "created_at": now,
        },
        {
            "user_id": traveler_id,
            "notification_id": f"{now}-002",
            "event_type": "booking_confirmed",
            "subject": "Flight Confirmed: New York (JFK) → Tokyo Haneda (HND) [PNR: TGO84K]",
            "message": f"Booking TG-2026-AX91K confirmed for 2 traveler(s) in Premium Economy departing {_future_date(14)}. Total paid: $1,906.32 USD.",
            "booking_id": "TG-2026-AX91K",
            "channel": "local_sns_simulation",
            "sns_message_id": "sim-sns-book-002",
            "status": "simulated",
            "read": False,
            "created_at": now,
        },
        {
            "user_id": traveler_id,
            "notification_id": f"{now}-003",
            "event_type": "booking_confirmed",
            "subject": "Hotel Confirmed: Caldera Azure Cliff Suites [PNR: SANT29]",
            "message": f"Booking TG-2026-HT24M confirmed for 2 guest(s) in Deluxe View (check-in {_future_date(40)}). Total paid: $1,542.24 USD.",
            "booking_id": "TG-2026-HT24M",
            "channel": "local_sns_simulation",
            "sns_message_id": "sim-sns-book-003",
            "status": "simulated",
            "read": False,
            "created_at": now,
        },
    ]

    return {
        "meta": {
            "app": "Travel Go",
            "schema_version": 1,
            "seeded_at": now,
        },
        "users": users,
        "listings": listings,
        "bookings": bookings,
        "reviews": reviews,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Repository Layer: LocalDemoStore (Persistent JSON) vs DynamoDBStore (AWS)
# ---------------------------------------------------------------------------


class LocalDemoStore:
    """Thread-safe persistent JSON datastore stored inside instance/demo_data.json."""

    mode = "demo"
    backend_label = "Local Demo Store (instance/demo_data.json)"

    def __init__(self, file_path: Path):
        self.file_path = file_path
        self._lock = threading.RLock()
        self._ensure_initialized()

    def _ensure_initialized(self) -> None:
        with self._lock:
            if not self.file_path.exists():
                seed = build_seed_data()
                self._write_unsafe(seed)
                logger.info("Seeded Local Demo datastore at %s", self.file_path)
            else:
                try:
                    data = self._read_unsafe()
                    if not isinstance(data, dict) or "listings" not in data:
                        raise ValueError("Invalid demo_data.json schema")
                except Exception as exc:
                    logger.warning("Re-initializing corrupted demo datastore: %s", exc)
                    self._write_unsafe(build_seed_data())

    def _read_unsafe(self) -> Dict[str, Any]:
        with self.file_path.open("r", encoding="utf-8") as fh:
            return json.load(fh)

    def _write_unsafe(self, data: Dict[str, Any]) -> None:
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.file_path.parent), prefix=".demo_", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as tmp_fh:
                json.dump(data, tmp_fh, indent=2, ensure_ascii=False)
            os.replace(tmp_name, self.file_path)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    # --- Users ---
    def get_user_by_id(self, user_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            user = data.get("users", {}).get(user_id)
            return dict(user) if user else None

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        target = email.strip().lower()
        with self._lock:
            data = self._read_unsafe()
            for user in data.get("users", {}).values():
                if user.get("email", "").strip().lower() == target:
                    return dict(user)
        return None

    def list_users(self) -> List[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            return [dict(u) for u in data.get("users", {}).values()]

    def create_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_unsafe()
            data.setdefault("users", {})[user["user_id"]] = user
            self._write_unsafe(data)
            return dict(user)

    def update_user(self, user_id: str, updates: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            user = data.get("users", {}).get(user_id)
            if not user:
                return None
            user.update(updates)
            data["users"][user_id] = user
            self._write_unsafe(data)
            return dict(user)

    # --- Listings ---
    def list_listings(self) -> List[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            return [dict(item) for item in data.get("listings", {}).values()]

    def get_listing(self, listing_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            item = data.get("listings", {}).get(listing_id)
            return dict(item) if item else None

    def save_listing(self, listing: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_unsafe()
            data.setdefault("listings", {})[listing["listing_id"]] = listing
            self._write_unsafe(data)
            return dict(listing)

    def delete_listing(self, listing_id: str) -> bool:
        with self._lock:
            data = self._read_unsafe()
            if listing_id in data.get("listings", {}):
                del data["listings"][listing_id]
                data["reviews"] = [
                    r for r in data.get("reviews", []) if r.get("listing_id") != listing_id
                ]
                self._write_unsafe(data)
                return True
            return False

    def adjust_listing_units(self, listing_id: str, delta: int) -> Tuple[bool, str, Optional[int]]:
        """Adjust available_units atomically by delta (negative reserves, positive restores)."""
        with self._lock:
            data = self._read_unsafe()
            item = data.get("listings", {}).get(listing_id)
            if not item:
                return False, "Listing not found.", None
            current = sanitize_int(item.get("available_units"), 0)
            total = sanitize_int(item.get("total_units"), max(current, 1))
            new_val = current + delta
            if delta < 0 and new_val < 0:
                return False, f"Only {current} unit(s) remaining for this listing.", current
            new_val = max(0, min(total if delta > 0 else new_val, new_val))
            item["available_units"] = new_val
            item["updated_at"] = utc_now_iso()
            data["listings"][listing_id] = item
            self._write_unsafe(data)
            return True, "Updated.", new_val

    # --- Bookings ---
    def list_bookings_by_user(self, user_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            items = [
                dict(b)
                for b in data.get("bookings", {}).values()
                if b.get("user_id") == user_id
            ]
        items.sort(key=lambda b: b.get("created_at", ""), reverse=True)
        return items

    def list_all_bookings(self) -> List[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            items = [dict(b) for b in data.get("bookings", {}).values()]
        items.sort(key=lambda b: b.get("created_at", ""), reverse=True)
        return items

    def get_booking(self, booking_id: str, user_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            booking = data.get("bookings", {}).get(booking_id)
            if not booking:
                return None
            if user_id and booking.get("user_id") != user_id:
                return None
            return dict(booking)

    def save_booking(self, booking: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_unsafe()
            data.setdefault("bookings", {})[booking["booking_id"]] = booking
            self._write_unsafe(data)
            return dict(booking)

    def delete_booking(self, booking_id: str, user_id: Optional[str] = None) -> bool:
        with self._lock:
            data = self._read_unsafe()
            booking = data.get("bookings", {}).get(booking_id)
            if not booking:
                return False
            if user_id and booking.get("user_id") != user_id:
                return False
            del data["bookings"][booking_id]
            self._write_unsafe(data)
            return True

    # --- Reviews ---
    def list_reviews(self, listing_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            items = [
                dict(r) for r in data.get("reviews", []) if r.get("listing_id") == listing_id
            ]
        items.sort(key=lambda r: r.get("created_at", ""), reverse=True)
        return items

    def add_review(self, review: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_unsafe()
            data.setdefault("reviews", []).append(review)
            listing = data.get("listings", {}).get(review["listing_id"])
            if listing:
                listing_reviews = [
                    r for r in data["reviews"] if r.get("listing_id") == review["listing_id"]
                ]
                avg_rating = sum(sanitize_float(r.get("rating"), 5) for r in listing_reviews) / max(
                    1, len(listing_reviews)
                )
                listing["rating"] = round(avg_rating, 1)
                listing["review_count"] = len(listing_reviews)
                listing["updated_at"] = utc_now_iso()
                data["listings"][review["listing_id"]] = listing
            self._write_unsafe(data)
            return dict(review)

    # --- Notifications ---
    def add_notification(self, notification: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_unsafe()
            data.setdefault("notifications", []).append(notification)
            self._write_unsafe(data)
            return dict(notification)

    def list_notifications_by_user(self, user_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            items = [
                dict(n)
                for n in data.get("notifications", [])
                if n.get("user_id") == user_id
            ]
        items.sort(key=lambda n: n.get("created_at", ""), reverse=True)
        return items

    def list_all_notifications(self) -> List[Dict[str, Any]]:
        with self._lock:
            data = self._read_unsafe()
            items = [dict(n) for n in data.get("notifications", [])]
        items.sort(key=lambda n: n.get("created_at", ""), reverse=True)
        return items

    def mark_notifications_read(
        self, user_id: str, notification_id: Optional[str] = None
    ) -> int:
        updated = 0
        with self._lock:
            data = self._read_unsafe()
            for notif in data.get("notifications", []):
                if notif.get("user_id") != user_id:
                    continue
                if notification_id and notif.get("notification_id") != notification_id:
                    continue
                if not notif.get("read"):
                    notif["read"] = True
                    updated += 1
            if updated:
                self._write_unsafe(data)
        return updated


class DynamoDBStore:
    """
    Production AWS DynamoDB datastore powered by Boto3 default credential provider chain.
    On Amazon EC2, Boto3 automatically uses the attached IAM Role / Instance Profile.
    """

    mode = "aws"
    backend_label = "Amazon DynamoDB (IAM Role)"

    def __init__(self, session_obj: boto3.Session, table_names: Dict[str, str]):
        self.dynamodb = session_obj.resource("dynamodb")
        self.client = session_obj.client("dynamodb")
        self.table_names = table_names
        self.users_tbl = self.dynamodb.Table(table_names["users"])
        self.listings_tbl = self.dynamodb.Table(table_names["listings"])
        self.bookings_tbl = self.dynamodb.Table(table_names["bookings"])
        self.reviews_tbl = self.dynamodb.Table(table_names["reviews"])
        self.notifications_tbl = self.dynamodb.Table(table_names["notifications"])
        self._verify_tables()
        self._seed_if_empty()

    def _verify_tables(self) -> None:
        for logical, name in self.table_names.items():
            self.client.describe_table(TableName=name)
            logger.info("Connected to DynamoDB table [%s]: %s", logical, name)

    def _seed_if_empty(self) -> None:
        """Seed initial catalog and default accounts only when tables are empty."""
        try:
            existing = self.listings_tbl.scan(Limit=1).get("Items", [])
            if not existing:
                seed = build_seed_data()
                with self.listings_tbl.batch_writer() as batch:
                    for item in seed["listings"].values():
                        batch.put_item(Item=native_to_dynamodb(item))
                logger.info("Seeded %d Travel Go listings into DynamoDB.", len(seed["listings"]))

            existing_users = self.users_tbl.scan(Limit=1).get("Items", [])
            if not existing_users:
                seed = build_seed_data()
                with self.users_tbl.batch_writer() as batch:
                    for user in seed["users"].values():
                        batch.put_item(Item=native_to_dynamodb(user))
                logger.info("Seeded initial Travel Go users into DynamoDB.")
        except (ClientError, BotoCoreError) as exc:
            logger.warning("Skipping auto-seed in DynamoDB: %s", exc)

    def _scan_all(self, table: Any) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        resp = table.scan()
        items.extend(resp.get("Items", []))
        while "LastEvaluatedKey" in resp:
            resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
            items.extend(resp.get("Items", []))
        return [decimal_to_native(i) for i in items]

    # --- Users ---
    def get_user_by_id(self, user_id: str) -> Optional[Dict[str, Any]]:
        resp = self.users_tbl.get_item(Key={"user_id": user_id})
        item = resp.get("Item")
        return decimal_to_native(item) if item else None

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        target = email.strip().lower()
        try:
            resp = self.users_tbl.query(
                IndexName="email-index",
                KeyConditionExpression=Key("email").eq(target),
                Limit=1,
            )
            items = resp.get("Items", [])
            return decimal_to_native(items[0]) if items else None
        except ClientError:
            # Fallback if GSI email-index has not been created yet
            for user in self._scan_all(self.users_tbl):
                if user.get("email", "").strip().lower() == target:
                    return user
            return None

    def list_users(self) -> List[Dict[str, Any]]:
        return self._scan_all(self.users_tbl)

    def create_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        self.users_tbl.put_item(Item=native_to_dynamodb(user))
        return dict(user)

    def update_user(self, user_id: str, updates: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        existing = self.get_user_by_id(user_id)
        if not existing:
            return None
        existing.update(updates)
        self.users_tbl.put_item(Item=native_to_dynamodb(existing))
        return existing

    # --- Listings ---
    def list_listings(self) -> List[Dict[str, Any]]:
        return self._scan_all(self.listings_tbl)

    def get_listing(self, listing_id: str) -> Optional[Dict[str, Any]]:
        resp = self.listings_tbl.get_item(Key={"listing_id": listing_id})
        item = resp.get("Item")
        return decimal_to_native(item) if item else None

    def save_listing(self, listing: Dict[str, Any]) -> Dict[str, Any]:
        self.listings_tbl.put_item(Item=native_to_dynamodb(listing))
        return dict(listing)

    def delete_listing(self, listing_id: str) -> bool:
        existing = self.get_listing(listing_id)
        if not existing:
            return False
        self.listings_tbl.delete_item(Key={"listing_id": listing_id})
        reviews = self.list_reviews(listing_id)
        with self.reviews_tbl.batch_writer() as batch:
            for r in reviews:
                batch.delete_item(
                    Key={"listing_id": listing_id, "review_id": r["review_id"]}
                )
        return True

    def adjust_listing_units(self, listing_id: str, delta: int) -> Tuple[bool, str, Optional[int]]:
        """Atomic conditional update on DynamoDB to prevent overbooking."""
        try:
            if delta < 0:
                needed = abs(delta)
                resp = self.listings_tbl.update_item(
                    Key={"listing_id": listing_id},
                    UpdateExpression="SET available_units = available_units - :n, updated_at = :ts",
                    ConditionExpression="available_units >= :n",
                    ExpressionAttributeValues={":n": needed, ":ts": utc_now_iso()},
                    ReturnValues="UPDATED_NEW",
                )
            else:
                resp = self.listings_tbl.update_item(
                    Key={"listing_id": listing_id},
                    UpdateExpression="SET available_units = available_units + :n, updated_at = :ts",
                    ExpressionAttributeValues={":n": delta, ":ts": utc_now_iso()},
                    ReturnValues="UPDATED_NEW",
                )
            new_val = int(resp.get("Attributes", {}).get("available_units", 0))
            return True, "Updated.", new_val
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ConditionalCheckFailedException":
                item = self.get_listing(listing_id)
                avail = sanitize_int(item.get("available_units"), 0) if item else 0
                return False, f"Only {avail} unit(s) remaining for this listing.", avail
            raise

    # --- Bookings ---
    def list_bookings_by_user(self, user_id: str) -> List[Dict[str, Any]]:
        resp = self.bookings_tbl.query(
            KeyConditionExpression=Key("user_id").eq(user_id)
        )
        items = [decimal_to_native(i) for i in resp.get("Items", [])]
        items.sort(key=lambda b: b.get("created_at", ""), reverse=True)
        return items

    def list_all_bookings(self) -> List[Dict[str, Any]]:
        items = self._scan_all(self.bookings_tbl)
        items.sort(key=lambda b: b.get("created_at", ""), reverse=True)
        return items

    def get_booking(self, booking_id: str, user_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
        if user_id:
            resp = self.bookings_tbl.get_item(
                Key={"user_id": user_id, "booking_id": booking_id}
            )
            item = resp.get("Item")
            return decimal_to_native(item) if item else None
        for b in self._scan_all(self.bookings_tbl):
            if b.get("booking_id") == booking_id:
                return b
        return None

    def save_booking(self, booking: Dict[str, Any]) -> Dict[str, Any]:
        self.bookings_tbl.put_item(Item=native_to_dynamodb(booking))
        return dict(booking)

    def delete_booking(self, booking_id: str, user_id: Optional[str] = None) -> bool:
        target = self.get_booking(booking_id, user_id=user_id)
        if not target:
            return False
        self.bookings_tbl.delete_item(
            Key={"user_id": target["user_id"], "booking_id": booking_id}
        )
        return True

    # --- Reviews ---
    def list_reviews(self, listing_id: str) -> List[Dict[str, Any]]:
        resp = self.reviews_tbl.query(
            KeyConditionExpression=Key("listing_id").eq(listing_id)
        )
        items = [decimal_to_native(i) for i in resp.get("Items", [])]
        items.sort(key=lambda r: r.get("created_at", ""), reverse=True)
        return items

    def add_review(self, review: Dict[str, Any]) -> Dict[str, Any]:
        self.reviews_tbl.put_item(Item=native_to_dynamodb(review))
        all_reviews = self.list_reviews(review["listing_id"])
        listing = self.get_listing(review["listing_id"])
        if listing:
            avg_rating = sum(sanitize_float(r.get("rating"), 5) for r in all_reviews) / max(
                1, len(all_reviews)
            )
            listing["rating"] = round(avg_rating, 1)
            listing["review_count"] = len(all_reviews)
            listing["updated_at"] = utc_now_iso()
            self.save_listing(listing)
        return dict(review)

    # --- Notifications ---
    def add_notification(self, notification: Dict[str, Any]) -> Dict[str, Any]:
        self.notifications_tbl.put_item(Item=native_to_dynamodb(notification))
        return dict(notification)

    def list_notifications_by_user(self, user_id: str) -> List[Dict[str, Any]]:
        resp = self.notifications_tbl.query(
            KeyConditionExpression=Key("user_id").eq(user_id),
            ScanIndexForward=False,
        )
        return [decimal_to_native(i) for i in resp.get("Items", [])]

    def list_all_notifications(self) -> List[Dict[str, Any]]:
        items = self._scan_all(self.notifications_tbl)
        items.sort(key=lambda n: n.get("created_at", ""), reverse=True)
        return items

    def mark_notifications_read(
        self, user_id: str, notification_id: Optional[str] = None
    ) -> int:
        updated = 0
        for notif in self.list_notifications_by_user(user_id):
            if notification_id and notif.get("notification_id") != notification_id:
                continue
            if not notif.get("read"):
                self.notifications_tbl.update_item(
                    Key={
                        "user_id": user_id,
                        "notification_id": notif["notification_id"],
                    },
                    UpdateExpression="SET #r = :val",
                    ExpressionAttributeNames={"#r": "read"},
                    ExpressionAttributeValues={":val": True},
                )
                updated += 1
        return updated


# ---------------------------------------------------------------------------
# Notification Layer: Amazon SNS vs Local SNS Simulation
# ---------------------------------------------------------------------------


class NotificationService:
    """Dispatches Travel Go events via Amazon SNS (AWS mode) or simulated SNS (Demo mode)."""

    def __init__(
        self,
        store: Any,
        mode: str,
        session_obj: Optional[boto3.Session] = None,
        topic_arn: str = "",
    ):
        self.store = store
        self.mode = mode
        self.topic_arn = topic_arn
        self.sns_client = None
        if mode == "aws" and session_obj and topic_arn:
            self.sns_client = session_obj.client("sns")

    def dispatch(
        self,
        user_id: str,
        event_type: str,
        subject: str,
        message: str,
        booking_id: str = "",
        recipient_email: str = "",
    ) -> Dict[str, Any]:
        ts = utc_now_iso()
        notif_id = f"{ts}-{uuid.uuid4().hex[:6]}"
        channel = "local_sns_simulation"
        sns_message_id = f"sim-sns-{uuid.uuid4().hex[:10]}"
        status = "simulated"

        if self.mode == "aws" and self.sns_client and self.topic_arn:
            channel = "aws_sns"
            try:
                resp = self.sns_client.publish(
                    TopicArn=self.topic_arn,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "user_id": {"DataType": "String", "StringValue": user_id},
                        "booking_id": {
                            "DataType": "String",
                            "StringValue": booking_id or "N/A",
                        },
                        "recipient_email": {
                            "DataType": "String",
                            "StringValue": recipient_email or "N/A",
                        },
                    },
                )
                sns_message_id = resp.get("MessageId", "")
                status = "sent"
                logger.info(
                    "[AWS SNS SENT] event=%s msg_id=%s booking=%s",
                    event_type,
                    sns_message_id,
                    booking_id or "-",
                )
            except (ClientError, NoCredentialsError, BotoCoreError) as exc:
                status = "failed"
                sns_message_id = f"error:{type(exc).__name__}"
                logger.error("[AWS SNS FAILED] event=%s error=%s", event_type, exc)
        else:
            logger.info(
                "[SNS SIMULATION] event=%s to=%s | %s :: %s",
                event_type,
                recipient_email or user_id,
                subject,
                message,
            )

        record = {
            "user_id": user_id,
            "notification_id": notif_id,
            "event_type": event_type,
            "subject": subject,
            "message": message,
            "booking_id": booking_id,
            "channel": channel,
            "sns_message_id": sns_message_id,
            "status": status,
            "read": False,
            "created_at": ts,
        }
        try:
            self.store.add_notification(record)
        except (ClientError, BotoCoreError) as exc:
            logger.error("Failed persisting notification record: %s", exc)
        return record


# ---------------------------------------------------------------------------
# Backend Bootstrap (Clean AWS / Local Demo Mode Separation)
# ---------------------------------------------------------------------------


def initialize_platform() -> Tuple[Any, NotificationService, Dict[str, Any]]:
    status_info: Dict[str, Any] = {
        "requested_mode": APP_MODE_REQUESTED,
        "active_mode": "demo",
        "aws_region": AWS_REGION,
        "dynamodb_tables": TABLE_CONFIG,
        "sns_topic_configured": bool(SNS_TOPIC_ARN),
        "sns_topic_arn_masked": (
            f"{SNS_TOPIC_ARN.split(':')[0]}:...:{SNS_TOPIC_ARN.split(':')[-1]}"
            if SNS_TOPIC_ARN and ":" in SNS_TOPIC_ARN
            else ""
        ),
        "auth_mechanism": "None (Local Demo Mode)",
        "fallback_reason": "",
    }

    if APP_MODE_REQUESTED in ("aws", "auto"):
        try:
            # Uses Boto3 default credential provider chain ONLY (EC2 IAM Role in production)
            aws_session = boto3.Session(region_name=AWS_REGION)
            if APP_MODE_REQUESTED == "auto":
                creds = aws_session.get_credentials()
                if creds is None:
                    raise NoCredentialsError()
            store = DynamoDBStore(aws_session, TABLE_CONFIG)
            notifier = NotificationService(
                store=store,
                mode="aws",
                session_obj=aws_session,
                topic_arn=SNS_TOPIC_ARN,
            )
            status_info["active_mode"] = "aws"
            status_info["auth_mechanism"] = "Boto3 Default Credential Chain (IAM Role)"
            logger.info("Travel Go started in AWS MODE (DynamoDB + SNS).")
            return store, notifier, status_info
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            if APP_MODE_REQUESTED == "aws":
                logger.error("AWS mode explicitly requested but unavailable: %s", exc)
                status_info["fallback_reason"] = (
                    f"AWS initialization failed ({type(exc).__name__}); falling back safely to Local Demo Mode. "
                    "Verify IAM Role permissions, DynamoDB tables, and AWS_REGION."
                )
            else:
                status_info["fallback_reason"] = (
                    f"AWS credentials/tables unavailable ({type(exc).__name__}); running persistent Local Demo Mode."
                )
                logger.info(
                    "Auto mode detected no reachable AWS resources (%s); using Local Demo Mode.",
                    type(exc).__name__,
                )

    store = LocalDemoStore(DEMO_DATA_PATH)
    notifier = NotificationService(store=store, mode="demo")
    status_info["active_mode"] = "demo"
    logger.info("Travel Go started in LOCAL DEMO MODE (%s).", DEMO_DATA_PATH)
    return store, notifier, status_info


# ---------------------------------------------------------------------------
# Flask Application Initialization
# ---------------------------------------------------------------------------

app = Flask(__name__)
app.secret_key = os.getenv("SECRET_KEY") or secrets.token_hex(32)
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    JSON_SORT_KEYS=False,
)

DATA_STORE, NOTIFIER, PLATFORM_INFO = initialize_platform()


# ---------------------------------------------------------------------------
# Auth & Error Helpers
# ---------------------------------------------------------------------------


def current_user_record() -> Optional[Dict[str, Any]]:
    uid = session.get("user_id")
    if not uid:
        return None
    try:
        return DATA_STORE.get_user_by_id(uid)
    except Exception as exc:
        logger.error("Error fetching current user: %s", exc)
        return None


def login_required_api(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user_record()
        if not user:
            return jsonify({"error": "Please sign in to continue."}), 401
        return fn(*args, **kwargs)

    return wrapper


def admin_required_api(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user_record()
        if not user:
            return jsonify({"error": "Authentication required."}), 401
        if user.get("role") != "admin":
            return jsonify({"error": "Admin privileges required."}), 403
        return fn(*args, **kwargs)

    return wrapper


def login_required_page(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not current_user_record():
            return redirect(url_for("auth_page", next=request.path))
        return fn(*args, **kwargs)

    return wrapper


def admin_required_page(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user_record()
        if not user:
            return redirect(url_for("auth_page", next=request.path))
        if user.get("role") != "admin":
            return render_template(
                "auth.html",
                access_denied=True,
                next_url=request.path,
            ), 403
        return fn(*args, **kwargs)

    return wrapper


@app.context_processor
def inject_globals() -> Dict[str, Any]:
    user = current_user_record()
    unread_count = 0
    if user:
        try:
            notifs = DATA_STORE.list_notifications_by_user(user["user_id"])
            unread_count = sum(1 for n in notifs if not n.get("read"))
        except Exception:
            unread_count = 0
    return {
        "current_user": public_user_dict(user),
        "platform_info": PLATFORM_INFO,
        "unread_notifications": unread_count,
        "currencies": VALID_CURRENCIES,
        "tier_options": TIER_OPTIONS,
        "promo_codes": PROMO_CODES,
    }


def handle_aws_exception(exc: Exception):
    logger.exception("AWS/Backend error: %s", exc)
    if isinstance(exc, NoCredentialsError):
        return (
            jsonify(
                {
                    "error": "AWS credentials not found. Attach an IAM Instance Profile on EC2 or switch to APP_MODE=demo."
                }
            ),
            503,
        )
    if isinstance(exc, ClientError):
        code = exc.response.get("Error", {}).get("Code", "AWSClientError")
        msg = exc.response.get("Error", {}).get("Message", "AWS service failure.")
        if code in ("AccessDenied", "AccessDeniedException", "UnrecognizedClientException"):
            return (
                jsonify({"error": f"AWS IAM permission error ({code}): {msg}"}),
                403,
            )
        return jsonify({"error": f"AWS service error ({code}): {msg}"}), 502
    return jsonify({"error": "An unexpected server error occurred."}), 500


@app.errorhandler(404)
def not_found(err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Resource not found."}), 404
    return render_template("explore.html", initial_error="The requested page or listing was not found."), 404


@app.errorhandler(500)
def server_error(err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Internal server error."}), 500
    return render_template("explore.html", initial_error="Something went wrong on the server."), 500


# ---------------------------------------------------------------------------
# Filtering Utility
# ---------------------------------------------------------------------------


def filter_and_sort_listings(
    listings: List[Dict[str, Any]], params: Dict[str, Any]
) -> List[Dict[str, Any]]:
    q = (params.get("q") or "").strip().lower()
    category = (params.get("category") or "").strip().lower()
    origin = (params.get("origin") or "").strip().lower()
    destination = (params.get("destination") or "").strip().lower()
    featured = (params.get("featured") or "").strip().lower()
    sort_by = (params.get("sort") or "featured").strip().lower()

    min_price = sanitize_float(params.get("min_price"), 0.0) if params.get("min_price") else None
    max_price = sanitize_float(params.get("max_price"), 0.0) if params.get("max_price") else None
    guests = sanitize_int(params.get("guests"), 0) if params.get("guests") else 0

    result = []
    for item in listings:
        if category and category != "all" and item.get("category", "").lower() != category:
            continue
        if featured in ("1", "true", "yes") and not item.get("featured"):
            continue
        if origin and origin not in item.get("origin", "").lower():
            continue
        if destination and destination not in (
            f"{item.get('destination', '')} {item.get('country', '')}".lower()
        ):
            continue
        if q:
            haystack = " ".join(
                [
                    item.get("title", ""),
                    item.get("provider", ""),
                    item.get("origin", ""),
                    item.get("destination", ""),
                    item.get("country", ""),
                    item.get("category", ""),
                    item.get("description", ""),
                    " ".join(item.get("amenities", [])),
                ]
            ).lower()
            if q not in haystack:
                continue
        price = sanitize_float(item.get("price"), 0.0)
        if min_price is not None and price < min_price:
            continue
        if max_price is not None and price > max_price:
            continue
        if guests > 0 and item.get("category") in ("flight", "package"):
            if sanitize_int(item.get("available_units"), 0) < guests:
                continue
        result.append(item)

    if sort_by == "price_asc":
        result.sort(key=lambda i: sanitize_float(i.get("price")))
    elif sort_by == "price_desc":
        result.sort(key=lambda i: sanitize_float(i.get("price")), reverse=True)
    elif sort_by == "rating":
        result.sort(key=lambda i: sanitize_float(i.get("rating")), reverse=True)
    elif sort_by == "availability":
        result.sort(key=lambda i: sanitize_int(i.get("available_units")), reverse=True)
    else:
        result.sort(
            key=lambda i: (bool(i.get("featured")), sanitize_float(i.get("rating"))),
            reverse=True,
        )
    return result


# ---------------------------------------------------------------------------
# HTML Page Routes
# ---------------------------------------------------------------------------


@app.route("/")
def index():
    all_listings = DATA_STORE.list_listings()
    featured = [l for l in all_listings if l.get("featured")][:6]
    if len(featured) < 6:
        featured = sorted(
            all_listings, key=lambda l: sanitize_float(l.get("rating")), reverse=True
        )[:6]

    counts = {
        "flight": sum(1 for l in all_listings if l.get("category") == "flight"),
        "hotel": sum(1 for l in all_listings if l.get("category") == "hotel"),
        "package": sum(1 for l in all_listings if l.get("category") == "package"),
        "total": len(all_listings),
    }

    popular_destinations = [
        {
            "name": "Santorini",
            "country": "Greece",
            "image": "/static/images/dest-santorini.jpg",
            "tagline": "Caldera suites & sunset sails",
            "from_price": 340,
        },
        {
            "name": "Tokyo",
            "country": "Japan",
            "image": "/static/images/dest-tokyo.jpg",
            "tagline": "Cherry blossoms & bullet trains",
            "from_price": 680,
        },
        {
            "name": "Bali",
            "country": "Indonesia",
            "image": "/static/images/dest-bali.jpg",
            "tagline": "Terraced villas & wellness spas",
            "from_price": 195,
        },
        {
            "name": "Interlaken",
            "country": "Switzerland",
            "image": "/static/images/dest-swiss.jpg",
            "tagline": "Glacier trains & alpine lakes",
            "from_price": 320,
        },
        {
            "name": "Dubai",
            "country": "UAE",
            "image": "/static/images/dest-dubai.svg",
            "tagline": "Skyline yachts & red dunes",
            "from_price": 240,
        },
        {
            "name": "Paris",
            "country": "France",
            "image": "/static/images/dest-paris.svg",
            "tagline": "Seine boutiques & fine dining",
            "from_price": 145,
        },
    ]

    return render_template(
        "index.html",
        featured_listings=featured,
        popular_destinations=popular_destinations,
        counts=counts,
        default_depart=_future_date(14),
        default_return=_future_date(21),
    )


@app.route("/explore")
def explore_page():
    listings = filter_and_sort_listings(DATA_STORE.list_listings(), request.args)
    return render_template(
        "explore.html",
        initial_listings=listings,
        filters=request.args.to_dict(),
    )


@app.route("/listings/<listing_id>")
def listing_detail_page(listing_id: str):
    listing = DATA_STORE.get_listing(listing_id)
    if not listing:
        abort(404)
    reviews = DATA_STORE.list_reviews(listing_id)
    related = [
        item
        for item in DATA_STORE.list_listings()
        if item.get("listing_id") != listing_id
        and (
            item.get("destination") == listing.get("destination")
            or item.get("category") == listing.get("category")
        )
    ][:3]
    user = current_user_record()
    is_saved = bool(user and listing_id in user.get("saved_listings", []))
    tiers = TIER_OPTIONS.get(listing.get("category", "package"), TIER_OPTIONS["package"])
    default_ci = listing.get("departure_date") or _future_date(14)
    default_co = listing.get("return_date") or _future_date(17)
    if listing.get("category") == "hotel":
        default_ci = _future_date(14)
        default_co = _future_date(17)
    return render_template(
        "listing_detail.html",
        listing=listing,
        reviews=reviews,
        related_listings=related,
        is_saved=is_saved,
        tiers=tiers,
        default_check_in=default_ci,
        default_check_out=default_co,
    )


@app.route("/bookings")
@login_required_page
def bookings_page():
    return render_template("bookings.html")


@app.route("/saved")
@login_required_page
def saved_page():
    return render_template("saved.html")


@app.route("/notifications")
@login_required_page
def notifications_page():
    return render_template("notifications.html")


@app.route("/auth")
def auth_page():
    return render_template(
        "auth.html",
        access_denied=False,
        next_url=request.args.get("next", ""),
    )


@app.route("/admin")
@admin_required_page
def admin_page():
    return render_template("admin.html")


# ---------------------------------------------------------------------------
# REST API Endpoints
# ---------------------------------------------------------------------------


@app.route("/api/health", methods=["GET"])
def api_health():
    return jsonify(
        {
            "status": "ok",
            "service": "Travel Go Cloud Booking Platform",
            "runtime_mode": PLATFORM_INFO["active_mode"],
            "requested_mode": PLATFORM_INFO["requested_mode"],
            "aws_region": PLATFORM_INFO["aws_region"],
            "backend_store": DATA_STORE.backend_label,
            "dynamodb_tables": TABLE_CONFIG,
            "sns_topic_configured": PLATFORM_INFO["sns_topic_configured"],
            "sns_channel": "aws_sns" if PLATFORM_INFO["active_mode"] == "aws" else "local_sns_simulation",
            "auth_mechanism": PLATFORM_INFO["auth_mechanism"],
            "fallback_reason": PLATFORM_INFO["fallback_reason"],
            "timestamp": utc_now_iso(),
        }
    )


# --- Authentication & Profile ---


@app.route("/api/auth/register", methods=["POST"])
def api_register():
    payload = request.get_json(silent=True) or {}
    full_name = (payload.get("full_name") or "").strip()
    email = (payload.get("email") or "").strip().lower()
    password = payload.get("password") or ""
    phone = (payload.get("phone") or "").strip()
    currency = (payload.get("preferred_currency") or "USD").strip().upper()

    if len(full_name) < 2:
        return jsonify({"error": "Please enter your full name (at least 2 characters)."}), 400
    if not EMAIL_RE.match(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 8:
        return jsonify({"error": "Password must be at least 8 characters long."}), 400
    if currency not in VALID_CURRENCIES:
        currency = "USD"

    try:
        if DATA_STORE.get_user_by_email(email):
            return jsonify({"error": "An account with this email already exists."}), 409

        user = {
            "user_id": f"usr-{uuid.uuid4().hex[:10]}",
            "full_name": full_name,
            "email": email,
            "password_hash": generate_password_hash(password),
            "phone": phone,
            "role": "traveler",
            "preferred_currency": currency,
            "sns_opt_in": True,
            "saved_listings": [],
            "created_at": utc_now_iso(),
        }
        DATA_STORE.create_user(user)
        session["user_id"] = user["user_id"]

        notif = NOTIFIER.dispatch(
            user_id=user["user_id"],
            event_type="account_welcome",
            subject="Welcome to Travel Go!",
            message=(
                f"Hi {full_name}, welcome aboard Travel Go. You will receive instant alerts "
                "for flight, hotel, and package bookings right here."
            ),
            recipient_email=email,
        )
        return (
            jsonify(
                {
                    "message": "Account created successfully.",
                    "user": public_user_dict(user),
                    "notification": notif,
                }
            ),
            201,
        )
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    payload = request.get_json(silent=True) or {}
    email = (payload.get("email") or "").strip().lower()
    password = payload.get("password") or ""

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    try:
        user = DATA_STORE.get_user_by_email(email)
        if not user or not check_password_hash(user.get("password_hash", ""), password):
            return jsonify({"error": "Invalid email or password."}), 401

        session["user_id"] = user["user_id"]
        return jsonify(
            {
                "message": f"Welcome back, {user.get('full_name', 'Traveler')}!",
                "user": public_user_dict(user),
            }
        )
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"message": "Signed out successfully."})


@app.route("/api/auth/me", methods=["GET"])
def api_me():
    user = current_user_record()
    if not user:
        return jsonify({"authenticated": False, "user": None})
    try:
        notifs = DATA_STORE.list_notifications_by_user(user["user_id"])
        unread = sum(1 for n in notifs if not n.get("read"))
    except Exception:
        unread = 0
    return jsonify(
        {
            "authenticated": True,
            "user": public_user_dict(user),
            "unread_notifications": unread,
        }
    )


@app.route("/api/auth/profile", methods=["PUT"])
@login_required_api
def api_update_profile():
    user = current_user_record()
    payload = request.get_json(silent=True) or {}
    updates: Dict[str, Any] = {}

    if "full_name" in payload:
        name = (payload.get("full_name") or "").strip()
        if len(name) < 2:
            return jsonify({"error": "Full name must be at least 2 characters."}), 400
        updates["full_name"] = name
    if "phone" in payload:
        updates["phone"] = (payload.get("phone") or "").strip()[:30]
    if "preferred_currency" in payload:
        curr = (payload.get("preferred_currency") or "USD").strip().upper()
        if curr in VALID_CURRENCIES:
            updates["preferred_currency"] = curr
    if "sns_opt_in" in payload:
        updates["sns_opt_in"] = bool(payload.get("sns_opt_in"))

    try:
        updated = DATA_STORE.update_user(user["user_id"], updates)
        return jsonify({"message": "Profile updated.", "user": public_user_dict(updated)})
    except Exception as exc:
        return handle_aws_exception(exc)


# --- Listings (Public Browse + Admin CRUD) ---


@app.route("/api/listings", methods=["GET"])
def api_list_listings():
    try:
        listings = filter_and_sort_listings(DATA_STORE.list_listings(), request.args)
        return jsonify({"listings": listings, "count": len(listings)})
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/listings/<listing_id>", methods=["GET"])
def api_get_listing(listing_id: str):
    try:
        listing = DATA_STORE.get_listing(listing_id)
        if not listing:
            return jsonify({"error": "Listing not found."}), 404
        reviews = DATA_STORE.list_reviews(listing_id)
        return jsonify(
            {
                "listing": listing,
                "reviews": reviews,
                "tiers": TIER_OPTIONS.get(listing["category"], TIER_OPTIONS["package"]),
            }
        )
    except Exception as exc:
        return handle_aws_exception(exc)


def _validate_listing_payload(
    payload: Dict[str, Any], is_create: bool = True, existing: Optional[Dict[str, Any]] = None
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    category = (payload.get("category") or (existing or {}).get("category") or "").strip().lower()
    if category not in VALID_CATEGORIES:
        return None, "Category must be flight, hotel, or package."

    title = (payload.get("title") if "title" in payload else (existing or {}).get("title", "")).strip()
    if len(title) < 4:
        return None, "Title must be at least 4 characters."

    destination = (
        payload.get("destination") if "destination" in payload else (existing or {}).get("destination", "")
    ).strip()
    if not destination:
        return None, "Destination is required."

    provider = (
        payload.get("provider") if "provider" in payload else (existing or {}).get("provider", "Travel Go Partner")
    ).strip()
    origin = (
        payload.get("origin") if "origin" in payload else (existing or {}).get("origin", destination)
    ).strip()
    country = (
        payload.get("country") if "country" in payload else (existing or {}).get("country", "")
    ).strip()
    duration = (
        payload.get("duration") if "duration" in payload else (existing or {}).get("duration", "Flexible")
    ).strip()
    description = (
        payload.get("description") if "description" in payload else (existing or {}).get("description", "")
    ).strip()
    if len(description) < 12:
        return None, "Description must be at least 12 characters."

    price = sanitize_float(payload.get("price") if "price" in payload else (existing or {}).get("price"), -1)
    if price <= 0 or price > 100000:
        return None, "Price must be a positive number."

    total_units = sanitize_int(
        payload.get("total_units") if "total_units" in payload else (existing or {}).get("total_units", 20), 20
    )
    if total_units < 1 or total_units > 1000:
        return None, "Total units must be between 1 and 1000."

    available_units = sanitize_int(
        payload.get("available_units")
        if "available_units" in payload
        else (total_units if is_create else (existing or {}).get("available_units", total_units)),
        total_units,
    )
    available_units = max(0, min(total_units, available_units))

    default_images = {
        "flight": "/static/images/dest-flight.jpg",
        "hotel": "/static/images/dest-santorini.jpg",
        "package": "/static/images/dest-tokyo.jpg",
    }
    image = (
        payload.get("image")
        if "image" in payload
        else (existing or {}).get("image", default_images[category])
    ).strip() or default_images[category]

    def _split_list(val: Any, fallback: List[str]) -> List[str]:
        if isinstance(val, list):
            return [str(x).strip() for x in val if str(x).strip()]
        if isinstance(val, str):
            return [x.strip() for x in val.split(",") if x.strip()]
        return fallback

    amenities = _split_list(
        payload.get("amenities") if "amenities" in payload else None,
        (existing or {}).get("amenities", ["Instant Confirmation", "Cloud Alerts"]),
    )
    highlights = _split_list(
        payload.get("highlights") if "highlights" in payload else None,
        (existing or {}).get("highlights", ["24/7 Travel Go support", "Digital voucher"]),
    )

    now = utc_now_iso()
    prefix = {"flight": "FLT", "hotel": "HTL", "package": "PKG"}[category]
    listing_id = (
        (existing or {}).get("listing_id")
        or (payload.get("listing_id") or "").strip().upper()
        or f"{prefix}-{random.randint(400, 999)}"
    )

    record = {
        "listing_id": listing_id,
        "category": category,
        "title": title,
        "provider": provider or "Travel Go Partner",
        "origin": origin or destination,
        "destination": destination,
        "country": country or "International",
        "image": image,
        "description": description,
        "price": round(price, 2),
        "duration": duration or "Flexible",
        "rating": sanitize_float((existing or {}).get("rating"), 4.8),
        "review_count": sanitize_int((existing or {}).get("review_count"), 0),
        "available_units": available_units,
        "total_units": total_units,
        "departure_date": (
            payload.get("departure_date")
            if "departure_date" in payload
            else (existing or {}).get("departure_date", _future_date(14))
        ),
        "return_date": (
            payload.get("return_date")
            if "return_date" in payload
            else (existing or {}).get("return_date", _future_date(21))
        ),
        "highlights": highlights,
        "amenities": amenities,
        "cancellation_policy": (
            payload.get("cancellation_policy")
            if "cancellation_policy" in payload
            else (existing or {}).get(
                "cancellation_policy", "Free cancellation up to 72 hours prior to departure."
            )
        ).strip(),
        "featured": bool(
            payload.get("featured") if "featured" in payload else (existing or {}).get("featured", False)
        ),
        "created_at": (existing or {}).get("created_at", now),
        "updated_at": now,
    }
    return record, None


@app.route("/api/listings", methods=["POST"])
@admin_required_api
def api_create_listing():
    payload = request.get_json(silent=True) or {}
    record, err = _validate_listing_payload(payload, is_create=True)
    if err:
        return jsonify({"error": err}), 400
    try:
        if DATA_STORE.get_listing(record["listing_id"]):
            record["listing_id"] = f"{record['listing_id']}-{random.randint(10, 99)}"
        saved = DATA_STORE.save_listing(record)
        return jsonify({"message": "Listing created successfully.", "listing": saved}), 201
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/listings/<listing_id>", methods=["PUT"])
@admin_required_api
def api_update_listing(listing_id: str):
    try:
        existing = DATA_STORE.get_listing(listing_id)
        if not existing:
            return jsonify({"error": "Listing not found."}), 404
        payload = request.get_json(silent=True) or {}
        record, err = _validate_listing_payload(payload, is_create=False, existing=existing)
        if err:
            return jsonify({"error": err}), 400
        record["listing_id"] = listing_id
        saved = DATA_STORE.save_listing(record)
        return jsonify({"message": "Listing updated successfully.", "listing": saved})
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/listings/<listing_id>", methods=["DELETE"])
@admin_required_api
def api_delete_listing(listing_id: str):
    try:
        deleted = DATA_STORE.delete_listing(listing_id)
        if not deleted:
            return jsonify({"error": "Listing not found."}), 404
        return jsonify({"message": f"Listing {listing_id} deleted."})
    except Exception as exc:
        return handle_aws_exception(exc)


# --- Saved / Wishlist ---


@app.route("/api/listings/<listing_id>/save", methods=["POST"])
@login_required_api
def api_toggle_saved(listing_id: str):
    user = current_user_record()
    try:
        if not DATA_STORE.get_listing(listing_id):
            return jsonify({"error": "Listing not found."}), 404
        saved_ids = list(user.get("saved_listings", []))
        if listing_id in saved_ids:
            saved_ids.remove(listing_id)
            is_saved = False
            msg = "Removed from Saved Trips."
        else:
            saved_ids.append(listing_id)
            is_saved = True
            msg = "Added to Saved Trips."
        DATA_STORE.update_user(user["user_id"], {"saved_listings": saved_ids})
        return jsonify({"message": msg, "saved": is_saved, "saved_listings": saved_ids})
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/saved", methods=["GET"])
@login_required_api
def api_get_saved():
    user = current_user_record()
    try:
        saved_ids = user.get("saved_listings", [])
        listings = []
        for lid in saved_ids:
            item = DATA_STORE.get_listing(lid)
            if item:
                listings.append(item)
        return jsonify({"listings": listings, "count": len(listings)})
    except Exception as exc:
        return handle_aws_exception(exc)


# --- Quotes & Bookings ---


@app.route("/api/bookings/quote", methods=["POST"])
def api_booking_quote():
    payload = request.get_json(silent=True) or {}
    listing_id = (payload.get("listing_id") or "").strip()
    if not listing_id:
        return jsonify({"error": "listing_id is required."}), 400
    try:
        listing = DATA_STORE.get_listing(listing_id)
        if not listing:
            return jsonify({"error": "Listing not found."}), 404
        quote = calculate_fare(
            listing=listing,
            guests=sanitize_int(payload.get("guests"), 1),
            tier_name=payload.get("tier") or "",
            check_in_str=payload.get("check_in_date") or _future_date(14),
            check_out_str=payload.get("check_out_date"),
            promo_code=payload.get("promo_code"),
        )
        quote["available_units"] = sanitize_int(listing.get("available_units"), 0)
        return jsonify({"quote": quote})
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/bookings", methods=["GET"])
@login_required_api
def api_list_bookings():
    user = current_user_record()
    scope = (request.args.get("scope") or "").strip().lower()
    try:
        if scope == "all" and user.get("role") == "admin":
            items = DATA_STORE.list_all_bookings()
        else:
            items = DATA_STORE.list_bookings_by_user(user["user_id"])
        return jsonify({"bookings": items, "count": len(items)})
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/bookings/<booking_id>", methods=["GET"])
@login_required_api
def api_get_booking(booking_id: str):
    user = current_user_record()
    try:
        owner_filter = None if user.get("role") == "admin" else user["user_id"]
        booking = DATA_STORE.get_booking(booking_id, user_id=owner_filter)
        if not booking:
            return jsonify({"error": "Booking not found."}), 404
        return jsonify({"booking": booking})
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/bookings", methods=["POST"])
@login_required_api
def api_create_booking():
    user = current_user_record()
    payload = request.get_json(silent=True) or {}

    listing_id = (payload.get("listing_id") or "").strip()
    check_in_str = (payload.get("check_in_date") or "").strip()
    check_out_str = (payload.get("check_out_date") or "").strip()
    guests = sanitize_int(payload.get("guests"), 1)
    tier = (payload.get("tier") or "").strip()
    traveler_name = (payload.get("traveler_name") or user.get("full_name", "")).strip()
    traveler_email = (payload.get("traveler_email") or user.get("email", "")).strip().lower()
    traveler_phone = (payload.get("traveler_phone") or user.get("phone", "")).strip()
    special_requests = (payload.get("special_requests") or "").strip()[:500]
    promo_code = (payload.get("promo_code") or "").strip().upper()

    if not listing_id:
        return jsonify({"error": "Listing ID is required."}), 400
    if guests < 1 or guests > 20:
        return jsonify({"error": "Guests/travelers must be between 1 and 20."}), 400
    ci = parse_iso_date(check_in_str)
    if not ci:
        return jsonify({"error": "Please select a valid departure / check-in date."}), 400
    if ci < date.today():
        return jsonify({"error": "Travel date cannot be in the past."}), 400
    if len(traveler_name) < 2:
        return jsonify({"error": "Lead traveler name is required."}), 400
    if not EMAIL_RE.match(traveler_email):
        return jsonify({"error": "Please enter a valid contact email."}), 400

    try:
        listing = DATA_STORE.get_listing(listing_id)
        if not listing:
            return jsonify({"error": "Selected listing does not exist."}), 404

        if listing.get("category") == "hotel":
            co = parse_iso_date(check_out_str)
            if not co or co <= ci:
                return jsonify({"error": "Check-out date must be after check-in date."}), 400
        else:
            if not check_out_str:
                check_out_str = (ci + timedelta(days=5)).isoformat()

        quote = calculate_fare(
            listing=listing,
            guests=guests,
            tier_name=tier,
            check_in_str=check_in_str,
            check_out_str=check_out_str,
            promo_code=promo_code,
        )
        units_needed = quote["inventory_units_needed"]

        ok, msg, remaining = DATA_STORE.adjust_listing_units(listing_id, -units_needed)
        if not ok:
            return jsonify({"error": msg, "available_units": remaining}), 409

        now = utc_now_iso()
        booking_id = generate_booking_id()
        pnr_code = generate_pnr()
        booking = {
            "user_id": user["user_id"],
            "booking_id": booking_id,
            "pnr_code": pnr_code,
            "listing_id": listing_id,
            "listing_title": listing["title"],
            "category": listing["category"],
            "provider": listing.get("provider", ""),
            "origin": listing.get("origin", ""),
            "destination": listing.get("destination", ""),
            "check_in_date": check_in_str,
            "check_out_date": check_out_str,
            "guests": quote["guests"],
            "tier": quote["tier"],
            "units_reserved": units_needed,
            "traveler_name": traveler_name,
            "traveler_email": traveler_email,
            "traveler_phone": traveler_phone,
            "special_requests": special_requests,
            "promo_code": quote["promo_code"],
            "base_amount": quote["base_amount"],
            "tax_amount": quote["tax_amount"],
            "discount_amount": quote["discount_amount"],
            "total_amount": quote["total_amount"],
            "currency": "USD",
            "status": "confirmed",
            "payment_status": "paid",
            "created_at": now,
            "updated_at": now,
        }
        try:
            DATA_STORE.save_booking(booking)
        except Exception:
            # Roll back inventory if booking write fails
            DATA_STORE.adjust_listing_units(listing_id, units_needed)
            raise

        cat_label = listing["category"].capitalize()
        notif = NOTIFIER.dispatch(
            user_id=user["user_id"],
            event_type="booking_confirmed",
            subject=f"{cat_label} Confirmed: {listing['title']} [PNR: {pnr_code}]",
            message=(
                f"Booking {booking_id} confirmed for {traveler_name} ({quote['billing_unit_label']}, "
                f"{quote['tier']}). Travel date: {check_in_str}. Total charged: ${quote['total_amount']:,.2f} USD."
            ),
            booking_id=booking_id,
            recipient_email=traveler_email,
        )

        return (
            jsonify(
                {
                    "message": f"Booking confirmed! Your PNR code is {pnr_code}.",
                    "booking": booking,
                    "notification": notif,
                    "remaining_units": remaining,
                }
            ),
            201,
        )
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/bookings/<booking_id>", methods=["PUT"])
@login_required_api
def api_update_booking(booking_id: str):
    user = current_user_record()
    payload = request.get_json(silent=True) or {}
    is_admin = user.get("role") == "admin"

    try:
        booking = DATA_STORE.get_booking(
            booking_id, user_id=None if is_admin else user["user_id"]
        )
        if not booking:
            return jsonify({"error": "Booking not found."}), 404

        changed_fields: List[str] = []
        old_status = booking.get("status", "confirmed")

        if "special_requests" in payload:
            booking["special_requests"] = (payload.get("special_requests") or "").strip()[:500]
            changed_fields.append("special requests")
        if "traveler_phone" in payload:
            booking["traveler_phone"] = (payload.get("traveler_phone") or "").strip()[:30]
            changed_fields.append("contact phone")

        new_status = (payload.get("status") or "").strip().lower()
        if new_status and new_status != old_status:
            if not is_admin:
                return jsonify({"error": "Only admins may change booking status directly."}), 403
            if new_status not in VALID_BOOKING_STATUSES:
                return jsonify({"error": "Invalid booking status."}), 400

            if new_status == "cancelled" and old_status != "cancelled":
                units = sanitize_int(booking.get("units_reserved"), booking.get("guests", 1))
                DATA_STORE.adjust_listing_units(booking["listing_id"], units)
                booking["payment_status"] = "refunded"
            elif old_status == "cancelled" and new_status != "cancelled":
                units = sanitize_int(booking.get("units_reserved"), booking.get("guests", 1))
                ok, msg, _ = DATA_STORE.adjust_listing_units(booking["listing_id"], -units)
                if not ok:
                    return jsonify({"error": f"Cannot reactivate: {msg}"}), 409
                booking["payment_status"] = "paid"

            booking["status"] = new_status
            changed_fields.append(f"status → {new_status}")

        booking["updated_at"] = utc_now_iso()
        DATA_STORE.save_booking(booking)

        notif = None
        if changed_fields:
            event_type = (
                "booking_cancelled"
                if new_status == "cancelled" and old_status != "cancelled"
                else ("trip_status_changed" if new_status and new_status != old_status else "booking_updated")
            )
            notif = NOTIFIER.dispatch(
                user_id=booking["user_id"],
                event_type=event_type,
                subject=f"Booking Update ({booking_id}): {', '.join(changed_fields)}",
                message=(
                    f"Your booking for {booking['listing_title']} (PNR: {booking['pnr_code']}) "
                    f"was updated: {', '.join(changed_fields)}."
                ),
                booking_id=booking_id,
                recipient_email=booking.get("traveler_email", ""),
            )

        return jsonify(
            {
                "message": "Booking updated successfully.",
                "booking": booking,
                "notification": notif,
            }
        )
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/bookings/<booking_id>/cancel", methods=["POST"])
@login_required_api
def api_cancel_booking(booking_id: str):
    user = current_user_record()
    is_admin = user.get("role") == "admin"

    try:
        booking = DATA_STORE.get_booking(
            booking_id, user_id=None if is_admin else user["user_id"]
        )
        if not booking:
            return jsonify({"error": "Booking not found."}), 404
        if booking.get("status") == "cancelled":
            return jsonify({"error": "Booking is already cancelled."}), 400

        units = sanitize_int(booking.get("units_reserved"), 1 if booking.get("category") == "hotel" else booking.get("guests", 1))
        DATA_STORE.adjust_listing_units(booking["listing_id"], units)

        booking["status"] = "cancelled"
        booking["payment_status"] = "refunded"
        booking["updated_at"] = utc_now_iso()
        DATA_STORE.save_booking(booking)

        notif = NOTIFIER.dispatch(
            user_id=booking["user_id"],
            event_type="booking_cancelled",
            subject=f"Booking Cancelled: {booking['listing_title']} [PNR: {booking['pnr_code']}]",
            message=(
                f"Booking {booking_id} has been cancelled. Refund of ${booking['total_amount']:,.2f} USD "
                f"has been initiated and {units} unit(s) were returned to inventory."
            ),
            booking_id=booking_id,
            recipient_email=booking.get("traveler_email", ""),
        )

        return jsonify(
            {
                "message": f"Booking {booking_id} cancelled and refund initiated.",
                "booking": booking,
                "notification": notif,
            }
        )
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/bookings/<booking_id>", methods=["DELETE"])
@admin_required_api
def api_delete_booking(booking_id: str):
    try:
        booking = DATA_STORE.get_booking(booking_id)
        if not booking:
            return jsonify({"error": "Booking not found."}), 404
        if booking.get("status") != "cancelled":
            units = sanitize_int(booking.get("units_reserved"), 1)
            DATA_STORE.adjust_listing_units(booking["listing_id"], units)
        DATA_STORE.delete_booking(booking_id, user_id=booking["user_id"])
        return jsonify({"message": f"Booking {booking_id} deleted."})
    except Exception as exc:
        return handle_aws_exception(exc)


# --- Reviews ---


@app.route("/api/listings/<listing_id>/reviews", methods=["POST"])
@login_required_api
def api_add_review(listing_id: str):
    user = current_user_record()
    payload = request.get_json(silent=True) or {}
    rating = sanitize_int(payload.get("rating"), 0)
    title = (payload.get("title") or "").strip()[:100]
    comment = (payload.get("comment") or "").strip()[:800]
    booking_id = (payload.get("booking_id") or "").strip()

    if rating < 1 or rating > 5:
        return jsonify({"error": "Please select a rating between 1 and 5 stars."}), 400
    if len(title) < 3:
        return jsonify({"error": "Please add a brief review headline."}), 400
    if len(comment) < 10:
        return jsonify({"error": "Review comment must be at least 10 characters."}), 400

    try:
        listing = DATA_STORE.get_listing(listing_id)
        if not listing:
            return jsonify({"error": "Listing not found."}), 404

        review = {
            "listing_id": listing_id,
            "review_id": f"rev-{uuid.uuid4().hex[:10]}",
            "user_id": user["user_id"],
            "user_name": user.get("full_name", "Traveler"),
            "booking_id": booking_id,
            "rating": rating,
            "title": title,
            "comment": comment,
            "created_at": utc_now_iso(),
        }
        saved = DATA_STORE.add_review(review)
        updated_listing = DATA_STORE.get_listing(listing_id)
        return (
            jsonify(
                {
                    "message": "Thank you! Your review has been published.",
                    "review": saved,
                    "listing_rating": updated_listing.get("rating") if updated_listing else rating,
                    "review_count": updated_listing.get("review_count") if updated_listing else 1,
                }
            ),
            201,
        )
    except Exception as exc:
        return handle_aws_exception(exc)


# --- Notifications (SNS) ---


@app.route("/api/notifications", methods=["GET"])
@login_required_api
def api_list_notifications():
    user = current_user_record()
    scope = (request.args.get("scope") or "").strip().lower()
    try:
        if scope == "all" and user.get("role") == "admin":
            items = DATA_STORE.list_all_notifications()
        else:
            items = DATA_STORE.list_notifications_by_user(user["user_id"])
        unread = sum(1 for n in items if not n.get("read"))
        return jsonify(
            {
                "notifications": items,
                "count": len(items),
                "unread_count": unread,
                "channel": "aws_sns" if PLATFORM_INFO["active_mode"] == "aws" else "local_sns_simulation",
            }
        )
    except Exception as exc:
        return handle_aws_exception(exc)


@app.route("/api/notifications/mark-read", methods=["POST"])
@login_required_api
def api_mark_notifications_read():
    user = current_user_record()
    payload = request.get_json(silent=True) or {}
    notif_id = (payload.get("notification_id") or "").strip() or None
    try:
        count = DATA_STORE.mark_notifications_read(user["user_id"], notif_id)
        return jsonify({"message": f"Marked {count} notification(s) as read.", "updated": count})
    except Exception as exc:
        return handle_aws_exception(exc)


# --- Admin Overview KPIs ---


@app.route("/api/admin/overview", methods=["GET"])
@admin_required_api
def api_admin_overview():
    try:
        listings = DATA_STORE.list_listings()
        bookings = DATA_STORE.list_all_bookings()
        notifications = DATA_STORE.list_all_notifications()
        users = DATA_STORE.list_users()

        active_bookings = [b for b in bookings if b.get("status") != "cancelled"]
        cancelled_bookings = [b for b in bookings if b.get("status") == "cancelled"]
        total_revenue = round(
            sum(sanitize_float(b.get("total_amount")) for b in active_bookings), 2
        )
        total_units_available = sum(sanitize_int(l.get("available_units")) for l in listings)

        by_category: Dict[str, Dict[str, Any]] = {
            c: {"count": 0, "revenue": 0.0, "bookings": 0} for c in VALID_CATEGORIES
        }
        for item in listings:
            cat = item.get("category", "package")
            if cat in by_category:
                by_category[cat]["count"] += 1
        for b in active_bookings:
            cat = b.get("category", "package")
            if cat in by_category:
                by_category[cat]["bookings"] += 1
                by_category[cat]["revenue"] = round(
                    by_category[cat]["revenue"] + sanitize_float(b.get("total_amount")), 2
                )

        return jsonify(
            {
                "kpis": {
                    "total_revenue": total_revenue,
                    "total_bookings": len(bookings),
                    "active_bookings": len(active_bookings),
                    "cancelled_bookings": len(cancelled_bookings),
                    "total_listings": len(listings),
                    "available_inventory": total_units_available,
                    "registered_users": len(users),
                    "sns_events_sent": len(notifications),
                },
                "by_category": by_category,
                "listings": sorted(listings, key=lambda l: l.get("listing_id", "")),
                "bookings": bookings,
                "notifications": notifications[:40],
                "platform": PLATFORM_INFO,
            }
        )
    except Exception as exc:
        return handle_aws_exception(exc)


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    port = sanitize_int(os.getenv("PORT", "5000"), 5000)
    debug_flag = os.getenv("FLASK_DEBUG", "false").strip().lower() in ("1", "true", "yes")
    logger.info("Starting Travel Go server on http://127.0.0.1:%d (mode=%s)", port, PLATFORM_INFO["active_mode"])
    app.run(host="0.0.0.0", port=port, debug=debug_flag)
