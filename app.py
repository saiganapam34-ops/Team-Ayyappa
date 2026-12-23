"""
BLISSFULL ABODES — Luxury Hotel & Resort Booking System
Single-file Flask backend with Amazon DynamoDB, Amazon SNS, AWS IAM (default
credential chain / EC2 instance profile), and persistent Local Demo Mode.
"""

from __future__ import annotations

import logging
import os
import re
import secrets
import threading
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from flask import (
    Flask,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# Load non-secret environment variables from .env if python-dotenv is installed
try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# AWS SDK (Boto3) — never uses hardcoded credentials; always relies on default
# credential provider chain (IAM Role / Instance Profile on Amazon EC2).
try:
    import boto3
    from boto3.dynamodb.conditions import Attr, Key
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    BOTO3_AVAILABLE = True
except ImportError:  # pragma: no cover
    boto3 = None
    Attr = None
    Key = None
    BotoCoreError = Exception
    ClientError = Exception
    NoCredentialsError = Exception
    BOTO3_AVAILABLE = False

# ---------------------------------------------------------------------------
# Configuration & Constants
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
LOCAL_DB_PATH = INSTANCE_DIR / "demo_data.json"
SECRET_KEY_PATH = INSTANCE_DIR / "secret_key"

APP_MODE = os.environ.get("APP_MODE", "local").strip().lower()
if APP_MODE not in ("local", "aws"):
    APP_MODE = "local"

AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1").strip()
DDB_ROOMS_TABLE = os.environ.get("DDB_ROOMS_TABLE", "BlissfullAbodes_Rooms").strip()
DDB_BOOKINGS_TABLE = os.environ.get("DDB_BOOKINGS_TABLE", "BlissfullAbodes_Bookings").strip()
DDB_USERS_TABLE = os.environ.get("DDB_USERS_TABLE", "BlissfullAbodes_Users").strip()
DDB_REVIEWS_TABLE = os.environ.get("DDB_REVIEWS_TABLE", "BlissfullAbodes_Reviews").strip()
DDB_NOTIFICATIONS_TABLE = os.environ.get(
    "DDB_NOTIFICATIONS_TABLE", "BlissfullAbodes_Notifications"
).strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()

ROOM_CATEGORIES = ["Standard", "Deluxe", "Suite", "Villa", "Penthouse"]
ROOM_STATUSES = ["available", "maintenance", "occupied"]
BOOKING_STATUSES = ["confirmed", "checked_in", "checked_out", "cancelled"]
ALLOWED_PAYMENT_METHODS = ["Credit / Debit Card", "UPI", "Net Banking", "Pay at Property"]

AMENITIES_CATALOG = [
    "King Bed",
    "Private Balcony",
    "Infinity Pool Access",
    "Complimentary Wi-Fi",
    "Rain Shower",
    "Soaking Tub",
    "Espresso Bar",
    "Butler Service",
    "Air Conditioning",
    "Private Plunge Pool",
    "Lake View",
    "Ocean View",
    "Garden Patio",
    "Rooftop Terrace",
    "Fireplace",
    "In-Room Spa",
    "Workspace Desk",
    "Smart TV",
    "Mini Bar",
    "Soundproof Windows",
]

ADDONS_CATALOG = [
    {
        "id": "breakfast",
        "name": "Artisanal Daily Breakfast",
        "description": "Seasonal farm-to-table morning spread for all guests",
        "price": 1200,
        "billing": "per_night",
    },
    {
        "id": "airport_transfer",
        "name": "Chauffeur Airport Transfer",
        "description": "Private luxury sedan pickup and drop-off",
        "price": 2800,
        "billing": "per_stay",
    },
    {
        "id": "spa_credit",
        "name": "Ayurvedic Spa Credit",
        "description": "60-minute signature botanical therapy for one",
        "price": 4500,
        "billing": "per_stay",
    },
    {
        "id": "candlelight_dinner",
        "name": "Terrace Candlelight Dinner",
        "description": "Five-course chef's tasting menu under the stars for two",
        "price": 5500,
        "billing": "per_stay",
    },
    {
        "id": "late_checkout",
        "name": "Late Checkout (4:00 PM)",
        "description": "Relax longer on departure day with guaranteed late exit",
        "price": 1800,
        "billing": "per_stay",
    },
]
ADDONS_MAP = {a["id"]: a for a in ADDONS_CATALOG}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("blissfull_abodes")


def _load_secret_key() -> str:
    env_key = os.environ.get("FLASK_SECRET_KEY", "").strip()
    if env_key:
        return env_key
    if SECRET_KEY_PATH.exists():
        stored = SECRET_KEY_PATH.read_text(encoding="utf-8").strip()
        if stored:
            return stored
    generated = secrets.token_hex(32)
    SECRET_KEY_PATH.write_text(generated, encoding="utf-8")
    return generated


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def today_iso(offset_days: int = 0) -> str:
    return (date.today() + timedelta(days=offset_days)).isoformat()


def to_decimal(value: Any) -> Any:
    """Recursively convert floats to Decimal for DynamoDB compatibility."""
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        return Decimal(str(round(value, 2)))
    if isinstance(value, dict):
        return {k: to_decimal(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_decimal(v) for v in value]
    return value


def from_decimal(value: Any) -> Any:
    """Recursively convert DynamoDB Decimals to JSON-serializable int/float."""
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, dict):
        return {k: from_decimal(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_decimal(v) for v in value]
    return value


def sanitize_user(user: Dict[str, Any]) -> Dict[str, Any]:
    """Strip password hash before returning user objects to clients."""
    return {k: v for k, v in user.items() if k != "password_hash"}


def compute_gst_rate(nightly_rate: float) -> float:
    """Standard Indian luxury hospitality GST slab: 12% <= 7500, 18% > 7500."""
    return 0.12 if nightly_rate <= 7500 else 0.18


def parse_iso_date(raw: str) -> Optional[date]:
    if not raw or not isinstance(raw, str):
        return None
    try:
        return date.fromisoformat(raw.strip())
    except ValueError:
        return None


def dates_overlap(start_a: str, end_a: str, start_b: str, end_b: str) -> bool:
    """Returns True when [start_a, end_a) overlaps [start_b, end_b)."""
    return start_a < end_b and start_b < end_a


def is_valid_email(email: str) -> bool:
    return bool(re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email or ""))


# ---------------------------------------------------------------------------
# Seed Data Factory (strictly Blissfull Abodes hotel domain)
# ---------------------------------------------------------------------------


def build_seed_data() -> Dict[str, Any]:
    now = utc_now_iso()
    guest_id = "USR-GUEST-001"
    admin_id = "USR-ADMIN-001"
    guest2_id = "USR-GUEST-002"

    users = [
        {
            "user_id": guest_id,
            "email": "guest@blissfullabodes.com",
            "full_name": "Meera Kapoor",
            "phone": "+91 98201 44512",
            "password_hash": generate_password_hash("Guest@123"),
            "role": "guest",
            "member_tier": "Gold",
            "created_at": now,
        },
        {
            "user_id": guest2_id,
            "email": "rohan.verma@example.com",
            "full_name": "Rohan Verma",
            "phone": "+91 98110 77823",
            "password_hash": generate_password_hash("Travel@123"),
            "role": "guest",
            "member_tier": "Classic",
            "created_at": now,
        },
        {
            "user_id": admin_id,
            "email": "admin@blissfullabodes.com",
            "full_name": "Arjun Nair",
            "phone": "+91 98450 90001",
            "password_hash": generate_password_hash("Admin@123"),
            "role": "admin",
            "member_tier": "Platinum",
            "created_at": now,
        },
    ]

    rooms = [
        {
            "room_id": "ROOM-101",
            "name": "Lakeview Royal Suite",
            "property_name": "Blissfull Abodes Udaipur",
            "city": "Udaipur",
            "category": "Suite",
            "price_per_night": 18500,
            "capacity": 3,
            "size_sqft": 780,
            "bed_type": "Canopy King Bed",
            "floor": 3,
            "view_type": "Lake Pichola View",
            "amenities": [
                "King Bed",
                "Lake View",
                "Private Balcony",
                "Soaking Tub",
                "Butler Service",
                "Espresso Bar",
                "Complimentary Wi-Fi",
                "Air Conditioning",
                "Smart TV",
            ],
            "image_url": "/static/images/room-garden.jpg",
            "description": (
                "Framed by hand-carved sandstone arches overlooking shimmering Lake Pichola, "
                "the Lakeview Royal Suite pairs heirloom Mewari craftsmanship with serene contemporary "
                "comfort. Unwind on your private veranda as lantern reflections dance across the water."
            ),
            "highlights": [
                "Private sunset terrace facing Lake Pichola",
                "Deep marble soaking tub with rose-petal bath rituals",
                "Dedicated 24-hour personal butler service",
            ],
            "status": "available",
            "rating_avg": 4.9,
            "rating_count": 2,
            "featured": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "room_id": "ROOM-102",
            "name": "Heritage Courtyard Deluxe",
            "property_name": "Blissfull Abodes Udaipur",
            "city": "Udaipur",
            "category": "Deluxe",
            "price_per_night": 9800,
            "capacity": 2,
            "size_sqft": 460,
            "bed_type": "Plush King Bed",
            "floor": 1,
            "view_type": "Fountain Courtyard View",
            "amenities": [
                "King Bed",
                "Garden Patio",
                "Rain Shower",
                "Complimentary Wi-Fi",
                "Air Conditioning",
                "Espresso Bar",
                "Workspace Desk",
                "Soundproof Windows",
            ],
            "image_url": "/static/images/room-deluxe.jpg",
            "description": (
                "Tucked beside our frangipani reflection courtyard, this luminous deluxe sanctuary "
                "features lime-plaster arched alcoves, walnut herringbone floors, and tailored linen "
                "drapes designed for unhurried rest."
            ),
            "highlights": [
                "Direct access to the tranquil olive & fountain courtyard",
                "Organic Egyptian cotton bedding and pillow menu",
                "Handcrafted terracotta tea & espresso station",
            ],
            "status": "available",
            "rating_avg": 4.7,
            "rating_count": 1,
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
        {
            "room_id": "ROOM-103",
            "name": "Maharani Terrace Penthouse",
            "property_name": "Blissfull Abodes Udaipur",
            "city": "Udaipur",
            "category": "Penthouse",
            "price_per_night": 28000,
            "capacity": 4,
            "size_sqft": 1280,
            "bed_type": "Two King Bedrooms",
            "floor": 5,
            "view_type": "360° Palace & Lake Panorama",
            "amenities": [
                "King Bed",
                "Rooftop Terrace",
                "Lake View",
                "Butler Service",
                "Fireplace",
                "In-Room Spa",
                "Soaking Tub",
                "Espresso Bar",
                "Mini Bar",
                "Complimentary Wi-Fi",
            ],
            "image_url": "/static/images/hero-resort.jpg",
            "description": (
                "Occupying the entire top crest of our Udaipur sanctuary, the Maharani Terrace "
                "Penthouse invites sweeping twilight vistas from its private wrap-around terrace, "
                "stone fireplace lounge, and secluded dining pergola."
            ),
            "highlights": [
                "Expansive 500 sq ft private rooftop lounge with fireplace",
                "In-suite private dining & curated cellar bar",
                "Complimentary arrival spa ritual for all guests",
            ],
            "status": "available",
            "rating_avg": 5.0,
            "rating_count": 1,
            "featured": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "room_id": "ROOM-201",
            "name": "Azure Horizon Pool Villa",
            "property_name": "Blissfull Abodes Goa",
            "city": "Goa",
            "category": "Villa",
            "price_per_night": 24500,
            "capacity": 4,
            "size_sqft": 1120,
            "bed_type": "Coastal Four-Poster King",
            "floor": 1,
            "view_type": "Arabian Sea View",
            "amenities": [
                "King Bed",
                "Private Plunge Pool",
                "Ocean View",
                "Private Balcony",
                "Butler Service",
                "Rain Shower",
                "In-Room Spa",
                "Mini Bar",
                "Complimentary Wi-Fi",
                "Air Conditioning",
            ],
            "image_url": "/static/images/room-villa.jpg",
            "description": (
                "Set directly above warm coastal dunes, this secluded villa wraps around a private "
                "infinity plunge pool framed by swaying palms, teak sun decks, and breezy sheer "
                "curtains opened to the Arabian Sea breeze."
            ),
            "highlights": [
                "Heated private infinity plunge pool with sea horizon",
                "Outdoor monsoon rain shower in walled stone garden",
                "Evening sunset cocktail service on your deck",
            ],
            "status": "available",
            "rating_avg": 4.9,
            "rating_count": 1,
            "featured": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "room_id": "ROOM-202",
            "name": "Palm Canopy Deluxe King",
            "property_name": "Blissfull Abodes Goa",
            "city": "Goa",
            "category": "Deluxe",
            "price_per_night": 11200,
            "capacity": 2,
            "size_sqft": 510,
            "bed_type": "King Bed",
            "floor": 2,
            "view_type": "Coconut Grove View",
            "amenities": [
                "King Bed",
                "Private Balcony",
                "Infinity Pool Access",
                "Rain Shower",
                "Complimentary Wi-Fi",
                "Air Conditioning",
                "Espresso Bar",
                "Smart TV",
            ],
            "image_url": "/static/images/room-deluxe.jpg",
            "description": (
                "Elevated amid whispering coconut palms, the Palm Canopy Deluxe balances minimalist "
                "Indo-Portuguese plasterwork, natural cane accents, and a sunlit daybed balcony."
            ),
            "highlights": [
                "Unrestricted access to the seafront infinity pool",
                "Oversized balcony with teak lounging daybed",
                "Botanical bath essentials crafted in South Goa",
            ],
            "status": "available",
            "rating_avg": 4.6,
            "rating_count": 0,
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
        {
            "room_id": "ROOM-203",
            "name": "Shoreline Garden Room",
            "property_name": "Blissfull Abodes Goa",
            "city": "Goa",
            "category": "Standard",
            "price_per_night": 7200,
            "capacity": 2,
            "size_sqft": 380,
            "bed_type": "Queen Bed",
            "floor": 1,
            "view_type": "Tropical Garden View",
            "amenities": [
                "Garden Patio",
                "Rain Shower",
                "Complimentary Wi-Fi",
                "Air Conditioning",
                "Workspace Desk",
                "Smart TV",
            ],
            "image_url": "/static/images/room-garden.jpg",
            "description": (
                "An intimate coastal retreat surrounded by hibiscus and bougainvillea gardens, "
                "steps from the quiet shoreline trail and our morning yoga pavilion."
            ),
            "highlights": [
                "Private shaded veranda for morning coffee",
                "Two-minute stroll to the quiet beach cove",
                "Complimentary sunrise coastal yoga session",
            ],
            "status": "available",
            "rating_avg": 4.5,
            "rating_count": 0,
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
        {
            "room_id": "ROOM-301",
            "name": "Amber Pavilion Heritage Suite",
            "property_name": "Blissfull Abodes Jaipur",
            "city": "Jaipur",
            "category": "Suite",
            "price_per_night": 16200,
            "capacity": 3,
            "size_sqft": 720,
            "bed_type": "King Bed",
            "floor": 2,
            "view_type": "Aravalli Hills View",
            "amenities": [
                "King Bed",
                "Private Balcony",
                "Soaking Tub",
                "Fireplace",
                "Espresso Bar",
                "Complimentary Wi-Fi",
                "Air Conditioning",
                "Mini Bar",
                "Butler Service",
            ],
            "image_url": "/static/images/room-garden.jpg",
            "description": (
                "Inspired by royal Jaipur garden pavilions, this spacious suite blends warm sandstone "
                "jharokha windows, hand-block-printed textiles, and serene views of the Aravalli ridge."
            ),
            "highlights": [
                "Custom brass soaking tub & private dressing salon",
                "Evening high tea served on your arched loggia",
                "Curated Rajasthani artisan art collection",
            ],
            "status": "available",
            "rating_avg": 4.8,
            "rating_count": 1,
            "featured": True,
            "created_at": now,
            "updated_at": now,
        },
        {
            "room_id": "ROOM-302",
            "name": "Pink City Veranda Room",
            "property_name": "Blissfull Abodes Jaipur",
            "city": "Jaipur",
            "category": "Standard",
            "price_per_night": 6900,
            "capacity": 2,
            "size_sqft": 395,
            "bed_type": "Queen Bed",
            "floor": 1,
            "view_type": "Rose Garden View",
            "amenities": [
                "Garden Patio",
                "Complimentary Wi-Fi",
                "Air Conditioning",
                "Rain Shower",
                "Workspace Desk",
                "Soundproof Windows",
            ],
            "image_url": "/static/images/room-garden.jpg",
            "description": (
                "Quiet, sunlit, and effortlessly charming, our Pink City Veranda Room opens onto "
                "fragrant rose beds and offers an inviting base after exploring Jaipur's palaces."
            ),
            "highlights": [
                "Shaded veranda with artisanal swing seating",
                "Curated walking map of hidden Old City gems",
                "Eligible for lower 12% GST hospitality slab",
            ],
            "status": "available",
            "rating_avg": 4.6,
            "rating_count": 0,
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
        {
            "room_id": "ROOM-401",
            "name": "Misty Coffee Estate Villa",
            "property_name": "Blissfull Abodes Coorg",
            "city": "Coorg",
            "category": "Villa",
            "price_per_night": 19900,
            "capacity": 4,
            "size_sqft": 1050,
            "bed_type": "King Bed + Lounge Sofa",
            "floor": 1,
            "view_type": "Misty Valley & Estate View",
            "amenities": [
                "King Bed",
                "Private Plunge Pool",
                "Fireplace",
                "Garden Patio",
                "In-Room Spa",
                "Espresso Bar",
                "Soaking Tub",
                "Complimentary Wi-Fi",
                "Soundproof Windows",
            ],
            "image_url": "/static/images/room-villa.jpg",
            "description": (
                "Suspended amid 40 acres of shade-grown Arabica plantations in the Western Ghats, "
                "this cedar-and-stone estate villa welcomes rolling morning mist, crackling hearth "
                "evenings, and absolute stillness."
            ),
            "highlights": [
                "Private guided dawn walk through coffee estates",
                "Wood-burning fireplace with cedarwood logs",
                "Temperature-controlled plunge deck overlooking the valley",
            ],
            "status": "available",
            "rating_avg": 4.8,
            "rating_count": 0,
            "featured": False,
            "created_at": now,
            "updated_at": now,
        },
    ]

    bookings = [
        {
            "booking_id": "BA-2026-1001",
            "room_id": "ROOM-101",
            "room_name": "Lakeview Royal Suite",
            "property_name": "Blissfull Abodes Udaipur",
            "city": "Udaipur",
            "user_id": guest_id,
            "guest_name": "Meera Kapoor",
            "guest_email": "guest@blissfullabodes.com",
            "guest_phone": "+91 98201 44512",
            "check_in": today_iso(7),
            "check_out": today_iso(10),
            "nights": 3,
            "guests": 2,
            "room_subtotal": 55500,
            "addons": [
                {"id": "breakfast", "name": "Artisanal Daily Breakfast", "cost": 3600},
                {"id": "airport_transfer", "name": "Chauffeur Airport Transfer", "cost": 2800},
            ],
            "addons_total": 6400,
            "tax_rate": 0.18,
            "taxes": 11142,
            "total_amount": 73042,
            "special_requests": "Anniversary setup with fresh jasmine flowers on arrival.",
            "status": "confirmed",
            "payment_status": "paid",
            "payment_method": "Credit / Debit Card",
            "created_at": today_iso(-3) + "T09:15:00+00:00",
            "updated_at": today_iso(-3) + "T09:15:00+00:00",
        },
        {
            "booking_id": "BA-2026-1002",
            "room_id": "ROOM-201",
            "room_name": "Azure Horizon Pool Villa",
            "property_name": "Blissfull Abodes Goa",
            "city": "Goa",
            "user_id": guest2_id,
            "guest_name": "Rohan Verma",
            "guest_email": "rohan.verma@example.com",
            "guest_phone": "+91 98110 77823",
            "check_in": today_iso(-1),
            "check_out": today_iso(2),
            "nights": 3,
            "guests": 2,
            "room_subtotal": 73500,
            "addons": [
                {"id": "candlelight_dinner", "name": "Terrace Candlelight Dinner", "cost": 5500}
            ],
            "addons_total": 5500,
            "tax_rate": 0.18,
            "taxes": 14220,
            "total_amount": 93220,
            "special_requests": "Prefer upper sun deck chairs shaded before noon.",
            "status": "checked_in",
            "payment_status": "paid",
            "payment_method": "UPI",
            "created_at": today_iso(-10) + "T14:30:00+00:00",
            "updated_at": today_iso(-1) + "T15:05:00+00:00",
        },
        {
            "booking_id": "BA-2026-1003",
            "room_id": "ROOM-301",
            "room_name": "Amber Pavilion Heritage Suite",
            "property_name": "Blissfull Abodes Jaipur",
            "city": "Jaipur",
            "user_id": guest_id,
            "guest_name": "Meera Kapoor",
            "guest_email": "guest@blissfullabodes.com",
            "guest_phone": "+91 98201 44512",
            "check_in": today_iso(-24),
            "check_out": today_iso(-21),
            "nights": 3,
            "guests": 2,
            "room_subtotal": 48600,
            "addons": [
                {"id": "breakfast", "name": "Artisanal Daily Breakfast", "cost": 3600}
            ],
            "addons_total": 3600,
            "tax_rate": 0.18,
            "taxes": 9396,
            "total_amount": 61596,
            "special_requests": "Quiet wing away from the main courtyard stairs.",
            "status": "checked_out",
            "payment_status": "paid",
            "payment_method": "Credit / Debit Card",
            "created_at": today_iso(-32) + "T11:20:00+00:00",
            "updated_at": today_iso(-21) + "T11:10:00+00:00",
        },
        {
            "booking_id": "BA-2026-1004",
            "room_id": "ROOM-401",
            "room_name": "Misty Coffee Estate Villa",
            "property_name": "Blissfull Abodes Coorg",
            "city": "Coorg",
            "user_id": guest2_id,
            "guest_name": "Rohan Verma",
            "guest_email": "rohan.verma@example.com",
            "guest_phone": "+91 98110 77823",
            "check_in": today_iso(14),
            "check_out": today_iso(16),
            "nights": 2,
            "guests": 3,
            "room_subtotal": 39800,
            "addons": [],
            "addons_total": 0,
            "tax_rate": 0.18,
            "taxes": 7164,
            "total_amount": 46964,
            "special_requests": "",
            "status": "cancelled",
            "payment_status": "refunded",
            "payment_method": "Net Banking",
            "created_at": today_iso(-5) + "T18:45:00+00:00",
            "updated_at": today_iso(-2) + "T08:10:00+00:00",
        },
    ]

    reviews = [
        {
            "room_id": "ROOM-101",
            "review_id": "REV-1001",
            "user_id": guest_id,
            "guest_name": "Meera Kapoor",
            "booking_id": "BA-2026-1001",
            "rating": 5,
            "title": "Unforgettable mornings over Lake Pichola",
            "comment": "Every detail felt intentional—from the warm brass tea ritual at dusk to the hush of the suite overlooking the water. Truly a sanctuary.",
            "stay_date": today_iso(-45),
            "created_at": today_iso(-42) + "T10:00:00+00:00",
        },
        {
            "room_id": "ROOM-101",
            "review_id": "REV-1002",
            "user_id": guest2_id,
            "guest_name": "Ananya Deshmukh",
            "booking_id": "",
            "rating": 5,
            "title": "Quiet luxury done to perfection",
            "comment": "Impeccable butler service without ever feeling intrusive. The marble soaking tub after an afternoon in Udaipur was pure bliss.",
            "stay_date": today_iso(-60),
            "created_at": today_iso(-58) + "T12:20:00+00:00",
        },
        {
            "room_id": "ROOM-102",
            "review_id": "REV-1003",
            "user_id": guest2_id,
            "guest_name": "Kabir Malhotra",
            "booking_id": "",
            "rating": 5,
            "title": "Peaceful courtyard escape",
            "comment": "Loved opening our French doors to the reflection pool every sunrise. Thoughtful design and remarkably comfortable linen bedding.",
            "stay_date": today_iso(-35),
            "created_at": today_iso(-33) + "T09:40:00+00:00",
        },
        {
            "room_id": "ROOM-103",
            "review_id": "REV-1004",
            "user_id": guest_id,
            "guest_name": "Priya Menon",
            "booking_id": "",
            "rating": 5,
            "title": "Worth every moment on the private terrace",
            "comment": "We hosted an intimate family celebration beneath the stars overlooking the palaces. The culinary team exceeded all expectations.",
            "stay_date": today_iso(-28),
            "created_at": today_iso(-26) + "T16:15:00+00:00",
        },
        {
            "room_id": "ROOM-201",
            "review_id": "REV-1005",
            "user_id": guest2_id,
            "guest_name": "Rohan Verma",
            "booking_id": "BA-2026-1002",
            "rating": 5,
            "title": "Sea breezes and effortless privacy",
            "comment": "The plunge pool overlooking the Arabian Sea made it nearly impossible to leave the villa. Easily our favorite coastal stay in Goa.",
            "stay_date": today_iso(-15),
            "created_at": today_iso(-12) + "T11:05:00+00:00",
        },
        {
            "room_id": "ROOM-301",
            "review_id": "REV-1006",
            "user_id": guest_id,
            "guest_name": "Meera Kapoor",
            "booking_id": "BA-2026-1003",
            "rating": 5,
            "title": "Warm heritage charm in Jaipur",
            "comment": "From evening high tea on the arched loggia to the thoughtful turn-down service, Amber Pavilion feels timeless and deeply welcoming.",
            "stay_date": today_iso(-24),
            "created_at": today_iso(-20) + "T13:30:00+00:00",
        },
    ]

    notifications = [
        {
            "notification_id": "NTF-1001",
            "event_type": "BOOKING_CONFIRMED",
            "recipient_email": "guest@blissfullabodes.com",
            "subject": "Reservation Confirmed — BA-2026-1001 | Blissfull Abodes Udaipur",
            "message": "Dear Meera Kapoor, your stay in Lakeview Royal Suite is confirmed. Check-in: "
            + today_iso(7)
            + ", Check-out: "
            + today_iso(10)
            + ". Total Paid: INR 73,042.",
            "booking_id": "BA-2026-1001",
            "delivery_mode": "local_simulated",
            "sns_message_id": "sim-sns-1001",
            "status": "simulated",
            "created_at": today_iso(-3) + "T09:15:02+00:00",
        },
        {
            "notification_id": "NTF-1002",
            "event_type": "GUEST_CHECKIN",
            "recipient_email": "rohan.verma@example.com",
            "subject": "Welcome to Blissfull Abodes Goa — Check-In Complete",
            "message": "Dear Rohan Verma, welcome to Azure Horizon Pool Villa (BA-2026-1002). Your concierge is available anytime.",
            "booking_id": "BA-2026-1002",
            "delivery_mode": "local_simulated",
            "sns_message_id": "sim-sns-1002",
            "status": "simulated",
            "created_at": today_iso(-1) + "T15:05:01+00:00",
        },
        {
            "notification_id": "NTF-1003",
            "event_type": "BOOKING_CANCELLED",
            "recipient_email": "rohan.verma@example.com",
            "subject": "Reservation Cancelled & Refund Initiated — BA-2026-1004",
            "message": "Dear Rohan Verma, your booking for Misty Coffee Estate Villa has been cancelled. Refund of INR 46,964 initiated.",
            "booking_id": "BA-2026-1004",
            "delivery_mode": "local_simulated",
            "sns_message_id": "sim-sns-1003",
            "status": "simulated",
            "created_at": today_iso(-2) + "T08:10:03+00:00",
        },
        {
            "notification_id": "NTF-1004",
            "event_type": "REVIEW_POSTED",
            "recipient_email": "admin@blissfullabodes.com",
            "subject": "New 5-Star Guest Review — Amber Pavilion Heritage Suite",
            "message": "Meera Kapoor left a 5/5 review for ROOM-301: 'Warm heritage charm in Jaipur'.",
            "booking_id": "BA-2026-1003",
            "delivery_mode": "local_simulated",
            "sns_message_id": "sim-sns-1004",
            "status": "simulated",
            "created_at": today_iso(-20) + "T13:30:04+00:00",
        },
    ]

    return {
        "users": users,
        "rooms": rooms,
        "bookings": bookings,
        "reviews": reviews,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Persistence Layer: Local JSON Store & Amazon DynamoDB Store
# ---------------------------------------------------------------------------


class LocalJSONStore:
    """Thread-safe persistent JSON storage inside instance/demo_data.json."""

    mode = "local"

    def __init__(self, filepath: Path) -> None:
        self.filepath = filepath
        self._lock = threading.RLock()
        self._ensure_initialized()

    def _ensure_initialized(self) -> None:
        import json

        with self._lock:
            if not self.filepath.exists():
                self.filepath.parent.mkdir(parents=True, exist_ok=True)
                self._write_unsafe(build_seed_data())
                logger.info("Seeded initial local demo database at %s", self.filepath)
            else:
                try:
                    data = json.loads(self.filepath.read_text(encoding="utf-8"))
                    if not isinstance(data, dict) or "rooms" not in data:
                        self._write_unsafe(build_seed_data())
                except Exception as exc:
                    logger.warning("Corrupt demo_data.json (%s); regenerating seed data.", exc)
                    self._write_unsafe(build_seed_data())

    def _read_unsafe(self) -> Dict[str, List[Dict[str, Any]]]:
        import json

        return json.loads(self.filepath.read_text(encoding="utf-8"))

    def _write_unsafe(self, data: Dict[str, List[Dict[str, Any]]]) -> None:
        import json

        tmp_path = self.filepath.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp_path, self.filepath)

    # Users
    def list_users(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._read_unsafe().get("users", []))

    def get_user_by_id(self, user_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            for u in self._read_unsafe().get("users", []):
                if u.get("user_id") == user_id:
                    return dict(u)
            return None

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        target = (email or "").strip().lower()
        with self._lock:
            for u in self._read_unsafe().get("users", []):
                if (u.get("email") or "").strip().lower() == target:
                    return dict(u)
            return None

    def put_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_unsafe()
            users = data.setdefault("users", [])
            users = [u for u in users if u.get("user_id") != user["user_id"]]
            users.append(user)
            data["users"] = users
            self._write_unsafe(data)
            return dict(user)

    # Rooms
    def list_rooms(self) -> List[Dict[str, Any]]:
        with self._lock:
            return sorted(
                self._read_unsafe().get("rooms", []), key=lambda r: r.get("room_id", "")
            )

    def get_room(self, room_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            for r in self._read_unsafe().get("rooms", []):
                if r.get("room_id") == room_id:
                    return dict(r)
            return None

    def put_room(self, room: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_unsafe()
            rooms = [r for r in data.get("rooms", []) if r.get("room_id") != room["room_id"]]
            rooms.append(room)
            data["rooms"] = rooms
            self._write_unsafe(data)
            return dict(room)

    def delete_room(self, room_id: str) -> bool:
        with self._lock:
            data = self._read_unsafe()
            original = data.get("rooms", [])
            filtered = [r for r in original if r.get("room_id") != room_id]
            if len(filtered) == len(original):
                return False
            data["rooms"] = filtered
            self._write_unsafe(data)
            return True

    # Bookings
    def list_bookings(self) -> List[Dict[str, Any]]:
        with self._lock:
            return sorted(
                self._read_unsafe().get("bookings", []),
                key=lambda b: b.get("created_at", ""),
                reverse=True,
            )

    def list_bookings_by_user(self, user_id: str) -> List[Dict[str, Any]]:
        return [b for b in self.list_bookings() if b.get("user_id") == user_id]

    def list_bookings_by_room(self, room_id: str) -> List[Dict[str, Any]]:
        return [b for b in self.list_bookings() if b.get("room_id") == room_id]

    def get_booking(self, booking_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            for b in self._read_unsafe().get("bookings", []):
                if b.get("booking_id") == booking_id:
                    return dict(b)
            return None

    def put_booking(self, booking: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_unsafe()
            bookings = [
                b for b in data.get("bookings", []) if b.get("booking_id") != booking["booking_id"]
            ]
            bookings.append(booking)
            data["bookings"] = bookings
            self._write_unsafe(data)
            return dict(booking)

    def delete_booking(self, booking_id: str) -> bool:
        with self._lock:
            data = self._read_unsafe()
            original = data.get("bookings", [])
            filtered = [b for b in original if b.get("booking_id") != booking_id]
            if len(filtered) == len(original):
                return False
            data["bookings"] = filtered
            self._write_unsafe(data)
            return True

    # Reviews
    def list_reviews(self, room_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            reviews = list(self._read_unsafe().get("reviews", []))
            if room_id:
                reviews = [r for r in reviews if r.get("room_id") == room_id]
            return sorted(reviews, key=lambda r: r.get("created_at", ""), reverse=True)

    def get_review(self, room_id: str, review_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            for r in self._read_unsafe().get("reviews", []):
                if r.get("room_id") == room_id and r.get("review_id") == review_id:
                    return dict(r)
            return None

    def put_review(self, review: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_unsafe()
            reviews = [
                r
                for r in data.get("reviews", [])
                if not (
                    r.get("room_id") == review["room_id"]
                    and r.get("review_id") == review["review_id"]
                )
            ]
            reviews.append(review)
            data["reviews"] = reviews
            self._write_unsafe(data)
            return dict(review)

    def delete_review(self, room_id: str, review_id: str) -> bool:
        with self._lock:
            data = self._read_unsafe()
            original = data.get("reviews", [])
            filtered = [
                r
                for r in original
                if not (r.get("room_id") == room_id and r.get("review_id") == review_id)
            ]
            if len(filtered) == len(original):
                return False
            data["reviews"] = filtered
            self._write_unsafe(data)
            return True

    # Notifications
    def list_notifications(self, recipient_email: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            notes = list(self._read_unsafe().get("notifications", []))
            if recipient_email:
                target = recipient_email.strip().lower()
                notes = [
                    n
                    for n in notes
                    if (n.get("recipient_email") or "").strip().lower() == target
                ]
            return sorted(notes, key=lambda n: n.get("created_at", ""), reverse=True)

    def put_notification(self, note: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_unsafe()
            notes = [
                n
                for n in data.get("notifications", [])
                if n.get("notification_id") != note["notification_id"]
            ]
            notes.append(note)
            data["notifications"] = notes
            self._write_unsafe(data)
            return dict(note)


class DynamoDBStore:
    """Amazon DynamoDB backend using Boto3's default credential chain (IAM Role / Instance Profile)."""

    mode = "aws"

    def __init__(self, region: str) -> None:
        if not BOTO3_AVAILABLE:
            raise RuntimeError("boto3 is required when APP_MODE=aws.")
        self.region = region
        self.resource = boto3.resource("dynamodb", region_name=region)
        self.rooms_table = self.resource.Table(DDB_ROOMS_TABLE)
        self.bookings_table = self.resource.Table(DDB_BOOKINGS_TABLE)
        self.users_table = self.resource.Table(DDB_USERS_TABLE)
        self.reviews_table = self.resource.Table(DDB_REVIEWS_TABLE)
        self.notifications_table = self.resource.Table(DDB_NOTIFICATIONS_TABLE)
        logger.info("Initialized DynamoDBStore in region %s", region)

    def _scan_all(self, table: Any, **kwargs: Any) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        response = table.scan(**kwargs)
        items.extend(response.get("Items", []))
        while "LastEvaluatedKey" in response:
            kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
            response = table.scan(**kwargs)
            items.extend(response.get("Items", []))
        return from_decimal(items)

    # Users
    def list_users(self) -> List[Dict[str, Any]]:
        return self._scan_all(self.users_table)

    def get_user_by_id(self, user_id: str) -> Optional[Dict[str, Any]]:
        resp = self.users_table.get_item(Key={"user_id": user_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        target = (email or "").strip().lower()
        try:
            resp = self.users_table.query(
                IndexName="EmailIndex",
                KeyConditionExpression=Key("email").eq(target),
                Limit=1,
            )
            items = resp.get("Items", [])
            return from_decimal(items[0]) if items else None
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ValidationException":
                items = self._scan_all(self.users_table, FilterExpression=Attr("email").eq(target))
                return items[0] if items else None
            raise

    def put_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        self.users_table.put_item(Item=to_decimal(user))
        return dict(user)

    # Rooms
    def list_rooms(self) -> List[Dict[str, Any]]:
        return sorted(self._scan_all(self.rooms_table), key=lambda r: r.get("room_id", ""))

    def get_room(self, room_id: str) -> Optional[Dict[str, Any]]:
        resp = self.rooms_table.get_item(Key={"room_id": room_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def put_room(self, room: Dict[str, Any]) -> Dict[str, Any]:
        self.rooms_table.put_item(Item=to_decimal(room))
        return dict(room)

    def delete_room(self, room_id: str) -> bool:
        existing = self.get_room(room_id)
        if not existing:
            return False
        self.rooms_table.delete_item(Key={"room_id": room_id})
        return True

    # Bookings
    def list_bookings(self) -> List[Dict[str, Any]]:
        return sorted(
            self._scan_all(self.bookings_table),
            key=lambda b: b.get("created_at", ""),
            reverse=True,
        )

    def list_bookings_by_user(self, user_id: str) -> List[Dict[str, Any]]:
        try:
            resp = self.bookings_table.query(
                IndexName="UserBookingsIndex",
                KeyConditionExpression=Key("user_id").eq(user_id),
                ScanIndexForward=False,
            )
            return from_decimal(resp.get("Items", []))
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ValidationException":
                items = self._scan_all(
                    self.bookings_table, FilterExpression=Attr("user_id").eq(user_id)
                )
                return sorted(items, key=lambda b: b.get("created_at", ""), reverse=True)
            raise

    def list_bookings_by_room(self, room_id: str) -> List[Dict[str, Any]]:
        try:
            resp = self.bookings_table.query(
                IndexName="RoomAvailabilityIndex",
                KeyConditionExpression=Key("room_id").eq(room_id),
            )
            return from_decimal(resp.get("Items", []))
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ValidationException":
                return self._scan_all(
                    self.bookings_table, FilterExpression=Attr("room_id").eq(room_id)
                )
            raise

    def get_booking(self, booking_id: str) -> Optional[Dict[str, Any]]:
        resp = self.bookings_table.get_item(Key={"booking_id": booking_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def put_booking(self, booking: Dict[str, Any]) -> Dict[str, Any]:
        self.bookings_table.put_item(Item=to_decimal(booking))
        return dict(booking)

    def delete_booking(self, booking_id: str) -> bool:
        existing = self.get_booking(booking_id)
        if not existing:
            return False
        self.bookings_table.delete_item(Key={"booking_id": booking_id})
        return True

    # Reviews (Composite key: room_id PK, review_id SK)
    def list_reviews(self, room_id: Optional[str] = None) -> List[Dict[str, Any]]:
        if room_id:
            resp = self.reviews_table.query(
                KeyConditionExpression=Key("room_id").eq(room_id)
            )
            items = from_decimal(resp.get("Items", []))
        else:
            items = self._scan_all(self.reviews_table)
        return sorted(items, key=lambda r: r.get("created_at", ""), reverse=True)

    def get_review(self, room_id: str, review_id: str) -> Optional[Dict[str, Any]]:
        resp = self.reviews_table.get_item(Key={"room_id": room_id, "review_id": review_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def put_review(self, review: Dict[str, Any]) -> Dict[str, Any]:
        self.reviews_table.put_item(Item=to_decimal(review))
        return dict(review)

    def delete_review(self, room_id: str, review_id: str) -> bool:
        existing = self.get_review(room_id, review_id)
        if not existing:
            return False
        self.reviews_table.delete_item(Key={"room_id": room_id, "review_id": review_id})
        return True

    # Notifications
    def list_notifications(self, recipient_email: Optional[str] = None) -> List[Dict[str, Any]]:
        if recipient_email:
            target = recipient_email.strip().lower()
            items = self._scan_all(
                self.notifications_table,
                FilterExpression=Attr("recipient_email").eq(target),
            )
        else:
            items = self._scan_all(self.notifications_table)
        return sorted(items, key=lambda n: n.get("created_at", ""), reverse=True)

    def put_notification(self, note: Dict[str, Any]) -> Dict[str, Any]:
        self.notifications_table.put_item(Item=to_decimal(note))
        return dict(note)


# ---------------------------------------------------------------------------
# Notification Service: Amazon SNS (AWS Mode) or Local Simulation
# ---------------------------------------------------------------------------


class NotificationService:
    def __init__(self, store: Any, mode: str, region: str, topic_arn: str) -> None:
        self.store = store
        self.mode = mode
        self.region = region
        self.topic_arn = topic_arn
        self._sns_client = None
        if self.mode == "aws" and BOTO3_AVAILABLE and self.topic_arn:
            self._sns_client = boto3.client("sns", region_name=self.region)

    def publish(
        self,
        event_type: str,
        recipient_email: str,
        subject: str,
        message: str,
        booking_id: str = "",
    ) -> Dict[str, Any]:
        note_id = f"NTF-{uuid.uuid4().hex[:8].upper()}"
        created_at = utc_now_iso()
        delivery_mode = "local_simulated"
        status = "simulated"
        sns_message_id = f"sim-sns-{uuid.uuid4().hex[:8]}"

        if self.mode == "aws" and self._sns_client and self.topic_arn:
            try:
                resp = self._sns_client.publish(
                    TopicArn=self.topic_arn,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "recipient_email": {
                            "DataType": "String",
                            "StringValue": recipient_email,
                        },
                        "booking_id": {
                            "DataType": "String",
                            "StringValue": booking_id or "N/A",
                        },
                    },
                )
                delivery_mode = "sns"
                status = "published"
                sns_message_id = resp.get("MessageId", "")
                logger.info("SNS published [%s] MessageId=%s", event_type, sns_message_id)
            except (ClientError, NoCredentialsError, BotoCoreError) as exc:
                delivery_mode = "sns"
                status = "failed"
                sns_message_id = ""
                logger.error("SNS publish failed [%s]: %s", event_type, exc)
        else:
            logger.info(
                "[SNS SIMULATED] %s -> %s | %s",
                event_type,
                recipient_email,
                subject,
            )

        record = {
            "notification_id": note_id,
            "event_type": event_type,
            "recipient_email": (recipient_email or "").strip().lower(),
            "subject": subject,
            "message": message,
            "booking_id": booking_id,
            "delivery_mode": delivery_mode,
            "sns_message_id": sns_message_id,
            "status": status,
            "created_at": created_at,
        }
        try:
            self.store.put_notification(record)
        except Exception as exc:
            logger.warning("Could not persist notification record: %s", exc)
        return record


# ---------------------------------------------------------------------------
# App Initialization
# ---------------------------------------------------------------------------

app = Flask(__name__)
app.config["SECRET_KEY"] = _load_secret_key()
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

if APP_MODE == "aws":
    try:
        db = DynamoDBStore(AWS_REGION)
        ACTIVE_MODE = "aws"
    except Exception as exc:
        logger.error("Failed to initialize DynamoDBStore (%s); falling back to local mode.", exc)
        db = LocalJSONStore(LOCAL_DB_PATH)
        ACTIVE_MODE = "local"
else:
    db = LocalJSONStore(LOCAL_DB_PATH)
    ACTIVE_MODE = "local"

notifier = NotificationService(db, ACTIVE_MODE, AWS_REGION, SNS_TOPIC_ARN)


# ---------------------------------------------------------------------------
# Auth & Error Helpers
# ---------------------------------------------------------------------------


def current_user() -> Optional[Dict[str, Any]]:
    uid = session.get("user_id")
    if not uid:
        return None
    try:
        user = db.get_user_by_id(uid)
        return sanitize_user(user) if user else None
    except Exception:
        return None


@app.context_processor
def inject_globals() -> Dict[str, Any]:
    return {
        "current_user": current_user(),
        "app_mode": ACTIVE_MODE,
        "aws_region": AWS_REGION,
        "sns_configured": bool(SNS_TOPIC_ARN),
        "current_year": date.today().year,
    }


def login_required(api: bool = True):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = current_user()
            if not user:
                if api:
                    return jsonify({"error": "Authentication required. Please sign in."}), 401
                return redirect(url_for("login_page", next=request.path))
            return fn(*args, **kwargs)

        return wrapper

    return decorator


def admin_required(api: bool = True):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = current_user()
            if not user:
                if api:
                    return jsonify({"error": "Authentication required."}), 401
                return redirect(url_for("login_page", next=request.path))
            if user.get("role") != "admin":
                if api:
                    return jsonify({"error": "Administrator access required."}), 403
                return redirect(url_for("home_page"))
            return fn(*args, **kwargs)

        return wrapper

    return decorator


def handle_aws_error(exc: Exception) -> Tuple[Any, int]:
    if isinstance(exc, NoCredentialsError):
        logger.error("AWS credentials missing: %s", exc)
        return (
            jsonify(
                {
                    "error": (
                        "AWS credentials not found. Attach an IAM Instance Profile to the EC2 "
                        "instance or switch APP_MODE=local for demo mode."
                    )
                }
            ),
            503,
        )
    if isinstance(exc, ClientError):
        code = exc.response.get("Error", {}).get("Code", "AWSClientError")
        msg = exc.response.get("Error", {}).get("Message", str(exc))
        logger.error("AWS ClientError [%s]: %s", code, msg)
        status_code = 403 if "AccessDenied" in code else 502
        return jsonify({"error": f"AWS service error ({code}). Check IAM permissions and table setup."}), status_code
    logger.exception("Unhandled server error: %s", exc)
    return jsonify({"error": "An unexpected server error occurred."}), 500


# ---------------------------------------------------------------------------
# Domain Business Logic Helpers
# ---------------------------------------------------------------------------


def is_room_available(
    room_id: str,
    check_in: str,
    check_out: str,
    exclude_booking_id: Optional[str] = None,
) -> Tuple[bool, Optional[Dict[str, Any]]]:
    room = db.get_room(room_id)
    if not room:
        return False, None
    if room.get("status") == "maintenance":
        return False, {"reason": "Room is currently undergoing maintenance."}

    bookings = db.list_bookings_by_room(room_id)
    for b in bookings:
        if exclude_booking_id and b.get("booking_id") == exclude_booking_id:
            continue
        if b.get("status") in ("cancelled", "checked_out"):
            continue
        if dates_overlap(check_in, check_out, b.get("check_in", ""), b.get("check_out", "")):
            return False, {
                "reason": "Room is already reserved for overlapping dates.",
                "booking_id": b.get("booking_id"),
                "check_in": b.get("check_in"),
                "check_out": b.get("check_out"),
            }
    return True, None


def calculate_booking_pricing(
    price_per_night: float, nights: int, addon_ids: List[str]
) -> Dict[str, Any]:
    room_subtotal = round(float(price_per_night) * nights, 2)
    selected_addons = []
    addons_total = 0.0
    seen = set()
    for aid in addon_ids or []:
        if aid in ADDONS_MAP and aid not in seen:
            seen.add(aid)
            item = ADDONS_MAP[aid]
            cost = item["price"] * nights if item["billing"] == "per_night" else item["price"]
            addons_total += cost
            selected_addons.append({"id": aid, "name": item["name"], "cost": round(cost, 2)})

    tax_rate = compute_gst_rate(float(price_per_night))
    taxable = room_subtotal + addons_total
    taxes = round(taxable * tax_rate)
    total_amount = round(taxable + taxes)
    return {
        "nights": nights,
        "room_subtotal": int(room_subtotal) if room_subtotal.is_integer() else room_subtotal,
        "addons": selected_addons,
        "addons_total": int(addons_total) if addons_total.is_integer() else addons_total,
        "tax_rate": tax_rate,
        "taxes": int(taxes),
        "total_amount": int(total_amount),
    }


def recalculate_room_rating(room_id: str) -> None:
    room = db.get_room(room_id)
    if not room:
        return
    reviews = db.list_reviews(room_id)
    count = len(reviews)
    avg = round(sum(float(r.get("rating", 0)) for r in reviews) / count, 1) if count else 0.0
    room["rating_avg"] = avg
    room["rating_count"] = count
    room["updated_at"] = utc_now_iso()
    db.put_room(room)


def generate_booking_id() -> str:
    return f"BA-{date.today().year}-{uuid.uuid4().hex[:6].upper()}"


def generate_room_id() -> str:
    return f"ROOM-{uuid.uuid4().hex[:4].upper()}"


# ---------------------------------------------------------------------------
# HTML Page Routes
# ---------------------------------------------------------------------------


@app.route("/")
def home_page():
    try:
        rooms = db.list_rooms()
        featured = [r for r in rooms if r.get("featured") and r.get("status") != "maintenance"][:3]
        if len(featured) < 3:
            featured = rooms[:3]
        cities = sorted({r.get("city", "") for r in rooms if r.get("city")})
        reviews = db.list_reviews()[:3]
    except Exception as exc:
        logger.error("Error loading home page: %s", exc)
        featured, cities, reviews, rooms = [], [], [], []
    return render_template(
        "index.html",
        featured_rooms=featured,
        total_rooms=len(rooms),
        cities=cities,
        testimonials=reviews,
        today=today_iso(0),
        tomorrow=today_iso(2),
    )


@app.route("/rooms")
def rooms_page():
    try:
        rooms = db.list_rooms()
        cities = sorted({r.get("city", "") for r in rooms if r.get("city")})
    except Exception:
        cities = []
    return render_template(
        "rooms.html",
        cities=cities,
        categories=ROOM_CATEGORIES,
        amenities=AMENITIES_CATALOG,
        today=today_iso(0),
        tomorrow=today_iso(2),
    )


@app.route("/rooms/<room_id>")
def room_detail_page(room_id: str):
    room = db.get_room(room_id)
    if not room:
        return render_template("404.html", message="The requested suite could not be found."), 404
    reviews = db.list_reviews(room_id)
    return render_template(
        "room_detail.html",
        room=room,
        reviews=reviews,
        addons=ADDONS_CATALOG,
        payment_methods=ALLOWED_PAYMENT_METHODS,
        today=today_iso(0),
        tomorrow=today_iso(2),
    )


@app.route("/my-bookings")
@login_required(api=False)
def my_bookings_page():
    return render_template(
        "my_bookings.html",
        addons=ADDONS_CATALOG,
        today=today_iso(0),
    )


@app.route("/admin")
@admin_required(api=False)
def admin_page():
    return render_template(
        "admin.html",
        categories=ROOM_CATEGORIES,
        room_statuses=ROOM_STATUSES,
        booking_statuses=BOOKING_STATUSES,
        amenities=AMENITIES_CATALOG,
    )


@app.route("/login")
def login_page():
    if current_user():
        return redirect(url_for("home_page"))
    return render_template("login.html")


@app.route("/register")
def register_page():
    if current_user():
        return redirect(url_for("home_page"))
    return render_template("register.html")


@app.errorhandler(404)
def not_found_handler(err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "API endpoint not found."}), 404
    return render_template("404.html", message="Page not found."), 404


@app.errorhandler(500)
def server_error_handler(err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Internal server error."}), 500
    return render_template("404.html", message="An unexpected error occurred."), 500


# ---------------------------------------------------------------------------
# System & Metadata APIs
# ---------------------------------------------------------------------------


@app.route("/api/health", methods=["GET"])
def api_health():
    return jsonify(
        {
            "status": "ok",
            "service": "Blissfull Abodes Hotel Booking System",
            "mode": ACTIVE_MODE,
            "configured_mode": APP_MODE,
            "aws_region": AWS_REGION,
            "boto3_available": BOTO3_AVAILABLE,
            "dynamodb_tables": {
                "rooms": DDB_ROOMS_TABLE,
                "bookings": DDB_BOOKINGS_TABLE,
                "users": DDB_USERS_TABLE,
                "reviews": DDB_REVIEWS_TABLE,
                "notifications": DDB_NOTIFICATIONS_TABLE,
            },
            "sns_topic_configured": bool(SNS_TOPIC_ARN),
            "timestamp": utc_now_iso(),
        }
    )


@app.route("/api/meta", methods=["GET"])
def api_meta():
    try:
        rooms = db.list_rooms()
        cities = sorted({r.get("city", "") for r in rooms if r.get("city")})
    except Exception as exc:
        return handle_aws_error(exc)
    return jsonify(
        {
            "cities": cities,
            "categories": ROOM_CATEGORIES,
            "amenities": AMENITIES_CATALOG,
            "addons": ADDONS_CATALOG,
            "payment_methods": ALLOWED_PAYMENT_METHODS,
            "gst_slabs": {"standard_threshold": 7500, "below_rate": 0.12, "above_rate": 0.18},
        }
    )


# ---------------------------------------------------------------------------
# Authentication APIs
# ---------------------------------------------------------------------------


@app.route("/api/auth/register", methods=["POST"])
def api_register():
    payload = request.get_json(silent=True) or {}
    full_name = str(payload.get("full_name", "")).strip()
    email = str(payload.get("email", "")).strip().lower()
    phone = str(payload.get("phone", "")).strip()
    password = str(payload.get("password", ""))

    if len(full_name) < 2:
        return jsonify({"error": "Please enter your full name."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Please provide a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400

    try:
        if db.get_user_by_email(email):
            return jsonify({"error": "An account with this email already exists."}), 409

        user = {
            "user_id": f"USR-{uuid.uuid4().hex[:8].upper()}",
            "email": email,
            "full_name": full_name,
            "phone": phone,
            "password_hash": generate_password_hash(password),
            "role": "guest",
            "member_tier": "Classic",
            "created_at": utc_now_iso(),
        }
        db.put_user(user)
        session["user_id"] = user["user_id"]

        notifier.publish(
            event_type="USER_WELCOME",
            recipient_email=email,
            subject="Welcome to Blissfull Abodes — Your Sanctuary Awaits",
            message=(
                f"Dear {full_name}, thank you for joining Blissfull Abodes. "
                "Explore our boutique retreats across Udaipur, Goa, Jaipur, and Coorg."
            ),
        )
        return jsonify({"message": "Account created successfully.", "user": sanitize_user(user)}), 201
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    payload = request.get_json(silent=True) or {}
    email = str(payload.get("email", "")).strip().lower()
    password = str(payload.get("password", ""))

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    try:
        user = db.get_user_by_email(email)
        if not user or not check_password_hash(user.get("password_hash", ""), password):
            return jsonify({"error": "Invalid email or password."}), 401
        session["user_id"] = user["user_id"]
        return jsonify({"message": "Signed in successfully.", "user": sanitize_user(user)})
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"message": "Signed out successfully."})


@app.route("/api/auth/me", methods=["GET"])
def api_me():
    user = current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None})
    return jsonify({"authenticated": True, "user": user})


# ---------------------------------------------------------------------------
# Rooms & Suites CRUD + Availability APIs
# ---------------------------------------------------------------------------


@app.route("/api/rooms", methods=["GET"])
def api_list_rooms():
    city = request.args.get("city", "").strip().lower()
    category = request.args.get("category", "").strip().lower()
    search = request.args.get("q", "").strip().lower()
    amenity_filter = [
        a.strip().lower() for a in request.args.get("amenities", "").split(",") if a.strip()
    ]
    sort_by = request.args.get("sort", "featured").strip().lower()
    include_maintenance = request.args.get("include_maintenance", "false").lower() == "true"

    try:
        guests = int(request.args.get("guests", 1) or 1)
    except ValueError:
        guests = 1
    try:
        min_price = float(request.args.get("min_price")) if request.args.get("min_price") else None
        max_price = float(request.args.get("max_price")) if request.args.get("max_price") else None
    except ValueError:
        return jsonify({"error": "Invalid price range filter."}), 400

    check_in_raw = request.args.get("check_in", "").strip()
    check_out_raw = request.args.get("check_out", "").strip()
    d_in = parse_iso_date(check_in_raw) if check_in_raw else None
    d_out = parse_iso_date(check_out_raw) if check_out_raw else None
    if (check_in_raw or check_out_raw) and (not d_in or not d_out or d_out <= d_in):
        return jsonify({"error": "Please select a valid check-in and check-out date range."}), 400

    try:
        rooms = db.list_rooms()
        all_bookings = db.list_bookings() if (d_in and d_out) else []
        user = current_user()
        is_admin = bool(user and user.get("role") == "admin")

        results = []
        for room in rooms:
            if not (is_admin and include_maintenance) and room.get("status") == "maintenance":
                continue
            if city and city != "all" and (room.get("city") or "").lower() != city:
                continue
            if category and category != "all" and (room.get("category") or "").lower() != category:
                continue
            if guests > int(room.get("capacity", 1)):
                continue
            price = float(room.get("price_per_night", 0))
            if min_price is not None and price < min_price:
                continue
            if max_price is not None and price > max_price:
                continue
            if search:
                haystack = " ".join(
                    [
                        room.get("name", ""),
                        room.get("property_name", ""),
                        room.get("city", ""),
                        room.get("category", ""),
                        room.get("description", ""),
                        " ".join(room.get("amenities", [])),
                    ]
                ).lower()
                if search not in haystack:
                    continue
            if amenity_filter:
                room_ams = {a.lower() for a in room.get("amenities", [])}
                if not all(req in room_ams for req in amenity_filter):
                    continue

            room_copy = dict(room)
            available = room.get("status") != "maintenance"
            unavailable_reason = "Under maintenance" if not available else None

            if d_in and d_out and available:
                ci, co = d_in.isoformat(), d_out.isoformat()
                for b in all_bookings:
                    if b.get("room_id") != room.get("room_id"):
                        continue
                    if b.get("status") in ("cancelled", "checked_out"):
                        continue
                    if dates_overlap(ci, co, b.get("check_in", ""), b.get("check_out", "")):
                        available = False
                        unavailable_reason = "Reserved for selected dates"
                        break

            room_copy["is_available"] = available
            room_copy["unavailable_reason"] = unavailable_reason
            if d_in and d_out:
                nights = (d_out - d_in).days
                room_copy["estimated_nights"] = nights
                room_copy["estimated_total"] = calculate_booking_pricing(price, nights, [])[
                    "total_amount"
                ]
            results.append(room_copy)

        if sort_by == "price_asc":
            results.sort(key=lambda r: float(r.get("price_per_night", 0)))
        elif sort_by == "price_desc":
            results.sort(key=lambda r: float(r.get("price_per_night", 0)), reverse=True)
        elif sort_by == "rating":
            results.sort(key=lambda r: float(r.get("rating_avg", 0)), reverse=True)
        elif sort_by == "capacity":
            results.sort(key=lambda r: int(r.get("capacity", 0)), reverse=True)
        else:
            results.sort(
                key=lambda r: (
                    not bool(r.get("featured")),
                    not bool(r.get("is_available")),
                    float(r.get("price_per_night", 0)),
                )
            )

        return jsonify({"count": len(results), "rooms": results})
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/rooms/<room_id>", methods=["GET"])
def api_get_room(room_id: str):
    try:
        room = db.get_room(room_id)
        if not room:
            return jsonify({"error": "Room not found."}), 404
        reviews = db.list_reviews(room_id)
        bookings = db.list_bookings_by_room(room_id)
        booked_ranges = [
            {
                "check_in": b.get("check_in"),
                "check_out": b.get("check_out"),
                "status": b.get("status"),
            }
            for b in bookings
            if b.get("status") not in ("cancelled", "checked_out")
        ]
        return jsonify({"room": room, "reviews": reviews, "booked_ranges": booked_ranges})
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/rooms/<room_id>/availability", methods=["GET"])
def api_room_availability(room_id: str):
    check_in_raw = request.args.get("check_in", "").strip()
    check_out_raw = request.args.get("check_out", "").strip()
    exclude_id = request.args.get("exclude_booking_id", "").strip() or None
    addon_ids = [a.strip() for a in request.args.get("addons", "").split(",") if a.strip()]

    d_in = parse_iso_date(check_in_raw)
    d_out = parse_iso_date(check_out_raw)
    if not d_in or not d_out or d_out <= d_in:
        return jsonify({"error": "Please select a valid check-in and check-out date."}), 400
    nights = (d_out - d_in).days
    if nights > 30:
        return jsonify({"error": "Maximum online stay duration is 30 nights."}), 400

    try:
        room = db.get_room(room_id)
        if not room:
            return jsonify({"error": "Room not found."}), 404
        available, conflict = is_room_available(
            room_id, d_in.isoformat(), d_out.isoformat(), exclude_booking_id=exclude_id
        )
        pricing = calculate_booking_pricing(float(room.get("price_per_night", 0)), nights, addon_ids)
        return jsonify(
            {
                "room_id": room_id,
                "check_in": d_in.isoformat(),
                "check_out": d_out.isoformat(),
                "available": available,
                "conflict": conflict,
                "pricing": pricing,
            }
        )
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/rooms", methods=["POST"])
@admin_required(api=True)
def api_create_room():
    payload = request.get_json(silent=True) or {}
    name = str(payload.get("name", "")).strip()
    city = str(payload.get("city", "")).strip()
    property_name = str(payload.get("property_name", "")).strip() or f"Blissfull Abodes {city}"
    category = str(payload.get("category", "Deluxe")).strip()

    if len(name) < 3:
        return jsonify({"error": "Room name must be at least 3 characters."}), 400
    if not city:
        return jsonify({"error": "City / destination is required."}), 400
    if category not in ROOM_CATEGORIES:
        return jsonify({"error": f"Invalid category. Choose from: {', '.join(ROOM_CATEGORIES)}"}), 400

    try:
        price = float(payload.get("price_per_night", 0))
        capacity = int(payload.get("capacity", 2))
        size_sqft = int(payload.get("size_sqft", 450))
        floor = int(payload.get("floor", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "Price, capacity, size, and floor must be valid numbers."}), 400

    if price <= 0 or capacity < 1 or capacity > 12:
        return jsonify({"error": "Price must be positive and capacity between 1 and 12."}), 400

    status = str(payload.get("status", "available")).strip().lower()
    if status not in ROOM_STATUSES:
        status = "available"

    amenities = payload.get("amenities", [])
    if isinstance(amenities, str):
        amenities = [a.strip() for a in amenities.split(",") if a.strip()]
    highlights = payload.get("highlights", [])
    if isinstance(highlights, str):
        highlights = [h.strip() for h in highlights.split("\n") if h.strip()]

    now = utc_now_iso()
    default_images = {
        "Standard": "/static/images/room-garden.jpg",
        "Deluxe": "/static/images/room-deluxe.jpg",
        "Suite": "/static/images/room-garden.jpg",
        "Villa": "/static/images/room-villa.jpg",
        "Penthouse": "/static/images/hero-resort.jpg",
    }
    room = {
        "room_id": generate_room_id(),
        "name": name,
        "property_name": property_name,
        "city": city,
        "category": category,
        "price_per_night": round(price, 2),
        "capacity": capacity,
        "size_sqft": size_sqft,
        "bed_type": str(payload.get("bed_type", "King Bed")).strip() or "King Bed",
        "floor": floor,
        "view_type": str(payload.get("view_type", "Courtyard View")).strip() or "Courtyard View",
        "amenities": amenities,
        "image_url": str(payload.get("image_url", "")).strip() or default_images.get(category, "/static/images/room-deluxe.jpg"),
        "description": str(payload.get("description", "")).strip()
        or "A serene luxury sanctuary crafted for unhurried rest and thoughtful hospitality.",
        "highlights": highlights,
        "status": status,
        "rating_avg": 0.0,
        "rating_count": 0,
        "featured": bool(payload.get("featured", False)),
        "created_at": now,
        "updated_at": now,
    }

    try:
        db.put_room(room)
        admin = current_user()
        notifier.publish(
            event_type="ROOM_STATUS_ALERT",
            recipient_email=admin["email"],
            subject=f"New Suite Added — {room['name']} ({room['city']})",
            message=f"{admin['full_name']} added {room['room_id']} ({room['name']}) at INR {int(price)}/night.",
        )
        return jsonify({"message": "Room created successfully.", "room": room}), 201
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/rooms/<room_id>", methods=["PUT"])
@admin_required(api=True)
def api_update_room(room_id: str):
    payload = request.get_json(silent=True) or {}
    try:
        room = db.get_room(room_id)
        if not room:
            return jsonify({"error": "Room not found."}), 404

        prev_status = room.get("status")
        for field in ("name", "property_name", "city", "bed_type", "view_type", "image_url", "description"):
            if field in payload:
                val = str(payload[field]).strip()
                if field == "name" and len(val) < 3:
                    return jsonify({"error": "Room name must be at least 3 characters."}), 400
                room[field] = val

        if "category" in payload:
            cat = str(payload["category"]).strip()
            if cat not in ROOM_CATEGORIES:
                return jsonify({"error": "Invalid room category."}), 400
            room["category"] = cat

        if "price_per_night" in payload:
            price = float(payload["price_per_night"])
            if price <= 0:
                return jsonify({"error": "Price must be greater than zero."}), 400
            room["price_per_night"] = round(price, 2)

        if "capacity" in payload:
            cap = int(payload["capacity"])
            if cap < 1 or cap > 12:
                return jsonify({"error": "Capacity must be between 1 and 12."}), 400
            room["capacity"] = cap

        if "size_sqft" in payload:
            room["size_sqft"] = int(payload["size_sqft"])
        if "floor" in payload:
            room["floor"] = int(payload["floor"])
        if "featured" in payload:
            room["featured"] = bool(payload["featured"])
        if "amenities" in payload:
            ams = payload["amenities"]
            room["amenities"] = (
                [a.strip() for a in ams.split(",") if a.strip()] if isinstance(ams, str) else list(ams)
            )
        if "highlights" in payload:
            hls = payload["highlights"]
            room["highlights"] = (
                [h.strip() for h in hls.split("\n") if h.strip()] if isinstance(hls, str) else list(hls)
            )
        if "status" in payload:
            st = str(payload["status"]).strip().lower()
            if st not in ROOM_STATUSES:
                return jsonify({"error": "Invalid status."}), 400
            room["status"] = st

        room["updated_at"] = utc_now_iso()
        db.put_room(room)

        if prev_status != room.get("status"):
            admin = current_user()
            notifier.publish(
                event_type="ROOM_STATUS_ALERT",
                recipient_email=admin["email"],
                subject=f"Room Status Changed — {room['name']} ({room['status'].upper()})",
                message=f"Room {room_id} status changed from {prev_status} to {room['status']} by {admin['full_name']}.",
            )

        return jsonify({"message": "Room updated successfully.", "room": room})
    except (TypeError, ValueError):
        return jsonify({"error": "Numeric fields contain invalid values."}), 400
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/rooms/<room_id>", methods=["DELETE"])
@admin_required(api=True)
def api_delete_room(room_id: str):
    try:
        room = db.get_room(room_id)
        if not room:
            return jsonify({"error": "Room not found."}), 404
        active = [
            b
            for b in db.list_bookings_by_room(room_id)
            if b.get("status") in ("confirmed", "checked_in")
        ]
        if active and request.args.get("force", "false").lower() != "true":
            return (
                jsonify(
                    {
                        "error": (
                            f"Cannot delete room with {len(active)} active reservation(s). "
                            "Cancel or check out active stays first, or set status to Maintenance."
                        )
                    }
                ),
                409,
            )
        db.delete_room(room_id)
        return jsonify({"message": f"Room {room_id} deleted successfully."})
    except Exception as exc:
        return handle_aws_error(exc)


# ---------------------------------------------------------------------------
# Bookings CRUD APIs
# ---------------------------------------------------------------------------


@app.route("/api/bookings", methods=["GET"])
@login_required(api=True)
def api_list_bookings():
    user = current_user()
    status_filter = request.args.get("status", "").strip().lower()
    search = request.args.get("q", "").strip().lower()

    try:
        if user.get("role") == "admin":
            bookings = db.list_bookings()
        else:
            bookings = db.list_bookings_by_user(user["user_id"])

        if status_filter and status_filter != "all":
            bookings = [b for b in bookings if (b.get("status") or "").lower() == status_filter]
        if search:
            bookings = [
                b
                for b in bookings
                if search
                in " ".join(
                    [
                        b.get("booking_id", ""),
                        b.get("room_name", ""),
                        b.get("guest_name", ""),
                        b.get("guest_email", ""),
                        b.get("city", ""),
                    ]
                ).lower()
            ]
        return jsonify({"count": len(bookings), "bookings": bookings})
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/bookings/<booking_id>", methods=["GET"])
@login_required(api=True)
def api_get_booking(booking_id: str):
    user = current_user()
    try:
        booking = db.get_booking(booking_id)
        if not booking:
            return jsonify({"error": "Booking not found."}), 404
        if user.get("role") != "admin" and booking.get("user_id") != user["user_id"]:
            return jsonify({"error": "You do not have permission to view this booking."}), 403
        return jsonify({"booking": booking})
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/bookings", methods=["POST"])
@login_required(api=True)
def api_create_booking():
    user = current_user()
    payload = request.get_json(silent=True) or {}

    room_id = str(payload.get("room_id", "")).strip()
    check_in_raw = str(payload.get("check_in", "")).strip()
    check_out_raw = str(payload.get("check_out", "")).strip()
    guest_name = str(payload.get("guest_name", "")).strip() or user["full_name"]
    guest_email = str(payload.get("guest_email", "")).strip().lower() or user["email"]
    guest_phone = str(payload.get("guest_phone", "")).strip() or user.get("phone", "")
    special_requests = str(payload.get("special_requests", "")).strip()[:500]
    payment_method = str(payload.get("payment_method", "Credit / Debit Card")).strip()
    addon_ids = payload.get("addons", [])
    if not isinstance(addon_ids, list):
        addon_ids = []

    if payment_method not in ALLOWED_PAYMENT_METHODS:
        payment_method = ALLOWED_PAYMENT_METHODS[0]
    if not room_id:
        return jsonify({"error": "Please select a room."}), 400
    if not is_valid_email(guest_email):
        return jsonify({"error": "Please provide a valid guest email address."}), 400

    d_in = parse_iso_date(check_in_raw)
    d_out = parse_iso_date(check_out_raw)
    if not d_in or not d_out:
        return jsonify({"error": "Valid check-in and check-out dates are required."}), 400
    if d_in < date.today():
        return jsonify({"error": "Check-in date cannot be in the past."}), 400
    if d_out <= d_in:
        return jsonify({"error": "Check-out date must be after check-in date."}), 400
    nights = (d_out - d_in).days
    if nights > 30:
        return jsonify({"error": "Maximum online reservation length is 30 nights."}), 400

    try:
        guests = int(payload.get("guests", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "Invalid guest count."}), 400

    try:
        room = db.get_room(room_id)
        if not room:
            return jsonify({"error": "Selected room does not exist."}), 404
        if guests < 1 or guests > int(room.get("capacity", 1)):
            return (
                jsonify(
                    {
                        "error": (
                            f"Guest count must be between 1 and {room['capacity']} "
                            f"for {room['name']}."
                        )
                    }
                ),
                400,
            )

        available, conflict = is_room_available(room_id, d_in.isoformat(), d_out.isoformat())
        if not available:
            return jsonify({"error": conflict.get("reason", "Room is unavailable for those dates.")}), 409

        pricing = calculate_booking_pricing(float(room["price_per_night"]), nights, addon_ids)
        booking_id = generate_booking_id()
        now = utc_now_iso()
        payment_status = "pending" if payment_method == "Pay at Property" else "paid"

        booking = {
            "booking_id": booking_id,
            "room_id": room_id,
            "room_name": room["name"],
            "property_name": room["property_name"],
            "city": room["city"],
            "user_id": user["user_id"],
            "guest_name": guest_name,
            "guest_email": guest_email,
            "guest_phone": guest_phone,
            "check_in": d_in.isoformat(),
            "check_out": d_out.isoformat(),
            "nights": pricing["nights"],
            "guests": guests,
            "room_subtotal": pricing["room_subtotal"],
            "addons": pricing["addons"],
            "addons_total": pricing["addons_total"],
            "tax_rate": pricing["tax_rate"],
            "taxes": pricing["taxes"],
            "total_amount": pricing["total_amount"],
            "special_requests": special_requests,
            "status": "confirmed",
            "payment_status": payment_status,
            "payment_method": payment_method,
            "created_at": now,
            "updated_at": now,
        }
        db.put_booking(booking)

        note = notifier.publish(
            event_type="BOOKING_CONFIRMED",
            recipient_email=guest_email,
            subject=f"Reservation Confirmed — {booking_id} | {room['property_name']}",
            message=(
                f"Dear {guest_name}, your reservation at {room['property_name']} "
                f"({room['name']}) is confirmed.\n"
                f"Reference: {booking_id}\n"
                f"Dates: {booking['check_in']} to {booking['check_out']} ({nights} night(s))\n"
                f"Guests: {guests}\n"
                f"Total Amount: INR {pricing['total_amount']:,} ({payment_status.upper()})"
            ),
            booking_id=booking_id,
        )

        return (
            jsonify(
                {
                    "message": "Reservation confirmed! A confirmation notification has been dispatched.",
                    "booking": booking,
                    "notification": note,
                }
            ),
            201,
        )
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/bookings/<booking_id>", methods=["PUT"])
@login_required(api=True)
def api_update_booking(booking_id: str):
    user = current_user()
    payload = request.get_json(silent=True) or {}

    try:
        booking = db.get_booking(booking_id)
        if not booking:
            return jsonify({"error": "Booking not found."}), 404
        is_admin = user.get("role") == "admin"
        if not is_admin and booking.get("user_id") != user["user_id"]:
            return jsonify({"error": "Not authorized to modify this booking."}), 403

        if booking.get("status") == "cancelled" and not is_admin:
            return jsonify({"error": "Cancelled reservations cannot be modified."}), 400

        room = db.get_room(booking["room_id"])
        if not room:
            return jsonify({"error": "Associated room no longer exists."}), 404

        new_check_in = str(payload.get("check_in", booking["check_in"])).strip()
        new_check_out = str(payload.get("check_out", booking["check_out"])).strip()
        new_guests = int(payload.get("guests", booking["guests"]))
        new_addons = (
            payload.get("addons")
            if isinstance(payload.get("addons"), list)
            else [a["id"] for a in booking.get("addons", [])]
        )

        dates_changed = (
            new_check_in != booking["check_in"] or new_check_out != booking["check_out"]
        )
        addons_changed = "addons" in payload

        if dates_changed or addons_changed:
            d_in = parse_iso_date(new_check_in)
            d_out = parse_iso_date(new_check_out)
            if not d_in or not d_out or d_out <= d_in:
                return jsonify({"error": "Check-out must be after check-in."}), 400
            if dates_changed and d_in < date.today() and not is_admin:
                return jsonify({"error": "Cannot move check-in to a past date."}), 400
            nights = (d_out - d_in).days
            if nights > 30:
                return jsonify({"error": "Maximum stay duration is 30 nights."}), 400

            available, conflict = is_room_available(
                booking["room_id"],
                d_in.isoformat(),
                d_out.isoformat(),
                exclude_booking_id=booking_id,
            )
            if not available:
                return jsonify({"error": conflict.get("reason", "Room unavailable for new dates.")}), 409

            pricing = calculate_booking_pricing(float(room["price_per_night"]), nights, new_addons)
            booking.update(
                {
                    "check_in": d_in.isoformat(),
                    "check_out": d_out.isoformat(),
                    "nights": pricing["nights"],
                    "room_subtotal": pricing["room_subtotal"],
                    "addons": pricing["addons"],
                    "addons_total": pricing["addons_total"],
                    "tax_rate": pricing["tax_rate"],
                    "taxes": pricing["taxes"],
                    "total_amount": pricing["total_amount"],
                }
            )

        if new_guests < 1 or new_guests > int(room.get("capacity", 1)):
            return (
                jsonify({"error": f"Guest count must be between 1 and {room['capacity']}."}),
                400,
            )
        booking["guests"] = new_guests

        if "special_requests" in payload:
            booking["special_requests"] = str(payload["special_requests"]).strip()[:500]
        if "guest_phone" in payload:
            booking["guest_phone"] = str(payload["guest_phone"]).strip()

        event_type = "BOOKING_MODIFIED"
        subject = f"Reservation Updated — {booking_id} | {booking['property_name']}"
        prev_status = booking.get("status")

        if "status" in payload and is_admin:
            new_status = str(payload["status"]).strip().lower()
            if new_status not in BOOKING_STATUSES:
                return jsonify({"error": "Invalid booking status."}), 400
            booking["status"] = new_status
            if new_status == "cancelled":
                booking["payment_status"] = "refunded" if booking["payment_status"] == "paid" else "pending"
                event_type = "BOOKING_CANCELLED"
                subject = f"Reservation Cancelled — {booking_id} | {booking['property_name']}"
            elif new_status == "checked_in":
                booking["payment_status"] = "paid"
                event_type = "GUEST_CHECKIN"
                subject = f"Welcome to {booking['property_name']} — Check-In Complete"
            elif new_status == "checked_out":
                event_type = "GUEST_CHECKOUT"
                subject = f"Thank You for Staying — {booking['property_name']}"

        booking["updated_at"] = utc_now_iso()
        db.put_booking(booking)

        message = (
            f"Dear {booking['guest_name']}, your booking {booking_id} for {booking['room_name']} "
            f"is now '{booking['status'].replace('_', ' ').upper()}'. "
            f"Dates: {booking['check_in']} to {booking['check_out']}. "
            f"Total: INR {booking['total_amount']:,}."
        )
        if booking["status"] != prev_status and booking["status"] == "cancelled":
            message += " Any eligible payment has been queued for refund."

        note = notifier.publish(
            event_type=event_type,
            recipient_email=booking["guest_email"],
            subject=subject,
            message=message,
            booking_id=booking_id,
        )
        return jsonify({"message": "Booking updated successfully.", "booking": booking, "notification": note})
    except (TypeError, ValueError):
        return jsonify({"error": "Invalid input data."}), 400
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/bookings/<booking_id>/cancel", methods=["POST"])
@login_required(api=True)
def api_cancel_booking(booking_id: str):
    user = current_user()
    try:
        booking = db.get_booking(booking_id)
        if not booking:
            return jsonify({"error": "Booking not found."}), 404
        if user.get("role") != "admin" and booking.get("user_id") != user["user_id"]:
            return jsonify({"error": "Not authorized to cancel this booking."}), 403
        if booking.get("status") == "cancelled":
            return jsonify({"error": "Booking is already cancelled."}), 400
        if booking.get("status") == "checked_out":
            return jsonify({"error": "Completed stays cannot be cancelled."}), 400

        was_paid = booking.get("payment_status") == "paid"
        booking["status"] = "cancelled"
        booking["payment_status"] = "refunded" if was_paid else "pending"
        booking["updated_at"] = utc_now_iso()
        db.put_booking(booking)

        refund_msg = (
            f"Refund of INR {booking['total_amount']:,} has been initiated to your original payment method."
            if was_paid
            else "No charge was applied."
        )
        note = notifier.publish(
            event_type="BOOKING_CANCELLED",
            recipient_email=booking["guest_email"],
            subject=f"Reservation Cancelled — {booking_id} | {booking['property_name']}",
            message=(
                f"Dear {booking['guest_name']}, your reservation {booking_id} for "
                f"{booking['room_name']} ({booking['check_in']} to {booking['check_out']}) "
                f"has been cancelled. {refund_msg}"
            ),
            booking_id=booking_id,
        )
        return jsonify(
            {
                "message": f"Booking cancelled. {refund_msg}",
                "booking": booking,
                "notification": note,
            }
        )
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/bookings/<booking_id>", methods=["DELETE"])
@admin_required(api=True)
def api_delete_booking(booking_id: str):
    try:
        if not db.delete_booking(booking_id):
            return jsonify({"error": "Booking not found."}), 404
        return jsonify({"message": f"Booking {booking_id} permanently deleted."})
    except Exception as exc:
        return handle_aws_error(exc)


# ---------------------------------------------------------------------------
# Guest Reviews APIs (DynamoDB composite key: room_id + review_id)
# ---------------------------------------------------------------------------


@app.route("/api/rooms/<room_id>/reviews", methods=["GET"])
def api_list_reviews(room_id: str):
    try:
        return jsonify({"reviews": db.list_reviews(room_id)})
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/reviews", methods=["GET"])
@admin_required(api=True)
def api_list_all_reviews():
    try:
        return jsonify({"reviews": db.list_reviews()})
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/rooms/<room_id>/reviews", methods=["POST"])
@login_required(api=True)
def api_create_review(room_id: str):
    user = current_user()
    payload = request.get_json(silent=True) or {}
    title = str(payload.get("title", "")).strip()
    comment = str(payload.get("comment", "")).strip()
    booking_id = str(payload.get("booking_id", "")).strip()

    try:
        rating = int(payload.get("rating", 0))
    except (TypeError, ValueError):
        return jsonify({"error": "Rating must be a number between 1 and 5."}), 400

    if rating < 1 or rating > 5:
        return jsonify({"error": "Rating must be between 1 and 5 stars."}), 400
    if len(title) < 3 or len(comment) < 10:
        return jsonify({"error": "Please provide a review title and at least 10 characters of feedback."}), 400

    try:
        room = db.get_room(room_id)
        if not room:
            return jsonify({"error": "Room not found."}), 404

        review = {
            "room_id": room_id,
            "review_id": f"REV-{uuid.uuid4().hex[:8].upper()}",
            "user_id": user["user_id"],
            "guest_name": user["full_name"],
            "booking_id": booking_id,
            "rating": rating,
            "title": title[:120],
            "comment": comment[:1000],
            "stay_date": str(payload.get("stay_date", today_iso(0)))[:10],
            "created_at": utc_now_iso(),
        }
        db.put_review(review)
        recalculate_room_rating(room_id)

        notifier.publish(
            event_type="REVIEW_POSTED",
            recipient_email="admin@blissfullabodes.com",
            subject=f"New {rating}-Star Review — {room['name']}",
            message=f"{user['full_name']} rated {room['name']} {rating}/5: '{title}'.",
            booking_id=booking_id,
        )
        return jsonify({"message": "Thank you! Your review has been published.", "review": review}), 201
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/rooms/<room_id>/reviews/<review_id>", methods=["DELETE"])
@login_required(api=True)
def api_delete_review(room_id: str, review_id: str):
    user = current_user()
    try:
        review = db.get_review(room_id, review_id)
        if not review:
            return jsonify({"error": "Review not found."}), 404
        if user.get("role") != "admin" and review.get("user_id") != user["user_id"]:
            return jsonify({"error": "Not authorized to delete this review."}), 403
        db.delete_review(room_id, review_id)
        recalculate_room_rating(room_id)
        return jsonify({"message": "Review deleted."})
    except Exception as exc:
        return handle_aws_error(exc)


# ---------------------------------------------------------------------------
# Notifications & Admin Analytics APIs
# ---------------------------------------------------------------------------


@app.route("/api/notifications", methods=["GET"])
@login_required(api=True)
def api_notifications():
    user = current_user()
    try:
        if user.get("role") == "admin":
            notes = db.list_notifications()
        else:
            notes = db.list_notifications(recipient_email=user["email"])
        return jsonify({"count": len(notes), "notifications": notes, "mode": ACTIVE_MODE})
    except Exception as exc:
        return handle_aws_error(exc)


@app.route("/api/notifications/test", methods=["POST"])
@admin_required(api=True)
def api_test_notification():
    user = current_user()
    payload = request.get_json(silent=True) or {}
    recipient = str(payload.get("recipient_email", "")).strip() or user["email"]
    subject = str(payload.get("subject", "Blissfull Abodes — SNS Health Check")).strip()
    message = str(
        payload.get(
            "message",
            f"Test notification triggered by {user['full_name']} in {ACTIVE_MODE.upper()} mode at {utc_now_iso()}.",
        )
    ).strip()
    note = notifier.publish(
        event_type="SYSTEM_TEST",
        recipient_email=recipient,
        subject=subject,
        message=message,
    )
    return jsonify({"message": f"Notification dispatched ({note['status']}).", "notification": note})


@app.route("/api/admin/stats", methods=["GET"])
@admin_required(api=True)
def api_admin_stats():
    try:
        rooms = db.list_rooms()
        bookings = db.list_bookings()
        users = db.list_users()
        reviews = db.list_reviews()
        notes = db.list_notifications()

        active_bookings = [b for b in bookings if b.get("status") in ("confirmed", "checked_in")]
        paid_revenue = sum(
            float(b.get("total_amount", 0))
            for b in bookings
            if b.get("payment_status") == "paid" and b.get("status") != "cancelled"
        )
        available_rooms = [r for r in rooms if r.get("status") != "maintenance"]
        checked_in_rooms = {
            b.get("room_id") for b in bookings if b.get("status") == "checked_in"
        }
        upcoming_checkins = [
            b
            for b in bookings
            if b.get("status") == "confirmed"
            and today_iso(0) <= b.get("check_in", "") <= today_iso(14)
        ]

        occupancy_rate = (
            round((len(checked_in_rooms) / len(available_rooms)) * 100, 1)
            if available_rooms
            else 0.0
        )

        # Revenue by city
        revenue_by_city: Dict[str, float] = {}
        bookings_by_city: Dict[str, int] = {}
        for b in bookings:
            if b.get("status") == "cancelled":
                continue
            city = b.get("city", "Other")
            revenue_by_city[city] = revenue_by_city.get(city, 0.0) + float(
                b.get("total_amount", 0)
            )
            bookings_by_city[city] = bookings_by_city.get(city, 0) + 1

        # Bookings by status
        status_breakdown = {s: 0 for s in BOOKING_STATUSES}
        for b in bookings:
            st = b.get("status", "confirmed")
            status_breakdown[st] = status_breakdown.get(st, 0) + 1

        return jsonify(
            {
                "kpis": {
                    "total_rooms": len(rooms),
                    "available_rooms": len(available_rooms),
                    "maintenance_rooms": len(rooms) - len(available_rooms),
                    "total_bookings": len(bookings),
                    "active_bookings": len(active_bookings),
                    "upcoming_checkins": len(upcoming_checkins),
                    "total_revenue": int(round(paid_revenue)),
                    "occupancy_rate": occupancy_rate,
                    "registered_guests": sum(1 for u in users if u.get("role") == "guest"),
                    "total_reviews": len(reviews),
                    "total_notifications": len(notes),
                },
                "revenue_by_city": [
                    {"city": city, "revenue": int(round(val)), "bookings": bookings_by_city.get(city, 0)}
                    for city, val in sorted(revenue_by_city.items(), key=lambda x: x[1], reverse=True)
                ],
                "status_breakdown": status_breakdown,
                "mode": ACTIVE_MODE,
                "aws_region": AWS_REGION,
                "sns_configured": bool(SNS_TOPIC_ARN),
            }
        )
    except Exception as exc:
        return handle_aws_error(exc)


# ---------------------------------------------------------------------------
# Application Entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    debug = os.environ.get("FLASK_DEBUG", "false").strip().lower() == "true"
    logger.info(
        "Starting Blissfull Abodes on http://127.0.0.1:%d [mode=%s, region=%s]",
        port,
        ACTIVE_MODE,
        AWS_REGION,
    )
    app.run(host="0.0.0.0", port=port, debug=debug)
