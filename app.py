"""
CaptureMoments - Indian Photographer Discovery & Booking Platform
Backend built with Python Flask & AWS SDK (Boto3: DynamoDB, SNS, CloudWatch Logs, IAM Role).

Tagline: "Every picture tells a story. Let us help you capture yours."
"""

import json
import logging
import os
import re
import secrets
import smtplib
import threading
import time
import uuid
from datetime import datetime, date
from decimal import Decimal
from email.message import EmailMessage
from functools import wraps

import boto3
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from flask import (
    Flask,
    flash,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash


# ---------------------------------------------------------------------------
# Configuration (Configurable via Environment Variables - No Hardcoded Keys)
# ---------------------------------------------------------------------------

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")  # Mumbai region for Indian users
STORAGE_MODE = os.environ.get("STORAGE_MODE", "auto").lower()  # auto | aws | local
LOCAL_DATA_FILE = os.environ.get(
    "LOCAL_DATA_FILE", os.path.join(BASE_DIR, "capturemoments_local_data.json")
)

# DynamoDB Table Names
TABLE_CUSTOMERS = os.environ.get("DDB_CUSTOMERS_TABLE", "CaptureMoments_Customers")
TABLE_PHOTOGRAPHERS = os.environ.get("DDB_PHOTOGRAPHERS_TABLE", "CaptureMoments_Photographers")
TABLE_BOOKINGS = os.environ.get("DDB_BOOKINGS_TABLE", "CaptureMoments_Bookings")
TABLE_REVIEWS = os.environ.get("DDB_REVIEWS_TABLE", "CaptureMoments_Reviews")
TABLE_ENQUIRIES = os.environ.get("DDB_ENQUIRIES_TABLE", "CaptureMoments_ContactEnquiries")
TABLE_ADMINS = os.environ.get("DDB_ADMINS_TABLE", "CaptureMoments_Admins")

# Amazon SNS & CloudWatch Configuration
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
CLOUDWATCH_LOG_GROUP = os.environ.get("CLOUDWATCH_LOG_GROUP", "/capturemoments/application")
CLOUDWATCH_LOG_STREAM = os.environ.get("CLOUDWATCH_LOG_STREAM", "flask-web-server")

# Optional Email OTP Delivery Configuration (SMTP or Amazon SES)
SMTP_HOST = os.environ.get("SMTP_HOST", "").strip()
SMTP_PORT = int(os.environ.get("SMTP_PORT", "587"))
SMTP_USER = os.environ.get("SMTP_USER", "").strip()
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "").strip()
SMTP_FROM = os.environ.get("SMTP_FROM", SMTP_USER or "no-reply@capturemoments.in").strip()
SES_SENDER_EMAIL = os.environ.get("SES_SENDER_EMAIL", "").strip()
OTP_EXPIRY_MINUTES = 10
OTP_MAX_ATTEMPTS = 5

# Configurable Admin Contact Details
ADMIN_CONTACT_CONFIG = {
    "mobile": os.environ.get("ADMIN_CONTACT_MOBILE", "+91 8309218534"),
    "mobile_href": os.environ.get("ADMIN_CONTACT_MOBILE_HREF", "+918309218534"),
    "email": os.environ.get("ADMIN_CONTACT_EMAIL", "srirampotnuru24@gmail.com"),
    "support_hours": os.environ.get("ADMIN_SUPPORT_HOURS", "Mon – Sat, 9:30 AM – 7:30 PM IST"),
    "office_city": os.environ.get("ADMIN_OFFICE_CITY", "Hyderabad & Vijayawada, India"),
}

# Business Constants
MAX_CONFIRMED_SHOOTS_PER_DAY = 3

INDIAN_LOCATIONS = [
    "Hyderabad",
    "Bengaluru",
    "Chennai",
    "Mumbai",
    "Vijayawada",
    "Tirupati",
    "Visakhapatnam",
    "Pune",
    "Delhi NCR",
    "Kochi",
]

EVENT_CATEGORIES = [
    "Wedding",
    "Pre-Wedding",
    "Engagement",
    "Birthday",
    "Events",
    "Portrait",
    "Fashion",
    "Product Photography",
    "Other",
]

PHOTOGRAPHY_STYLES = [
    "Candid",
    "Traditional",
    "Cinematic",
    "Editorial",
    "Lifestyle",
    "Commercial",
    "Documentary",
]

PHOTOGRAPHY_QUOTES = [
    "Photography is the art of preserving moments that time cannot bring back.",
    "A photograph captures a moment; a memory keeps it forever.",
    "Every picture tells a story. Let us help you capture yours.",
]

ROLE_CONFIG = {
    "customer": {
        "table": TABLE_CUSTOMERS,
        "pk": "customer_id",
        "dashboard": "customer_dashboard",
        "label": "Customer",
    },
    "photographer": {
        "table": TABLE_PHOTOGRAPHERS,
        "pk": "photographer_id",
        "dashboard": "photographer_dashboard",
        "label": "Photographer",
    },
    "admin": {
        "table": TABLE_ADMINS,
        "pk": "admin_id",
        "dashboard": "admin_dashboard",
        "label": "Admin",
    },
}


# ---------------------------------------------------------------------------
# CloudWatch Logging Handler (Uses IAM Role / Boto3 Standard Credential Chain)
# ---------------------------------------------------------------------------

class CloudWatchLogsHandler(logging.Handler):
    """Sends application logs to Amazon CloudWatch Logs via Boto3 without hardcoded credentials."""

    def __init__(self, log_group: str, log_stream: str, region: str):
        super().__init__()
        self.log_group = log_group
        self.log_stream = log_stream
        self.region = region
        self.client = None
        self.sequence_token = None
        self.enabled = False
        self._lock = threading.Lock()
        self._init_client()

    def _init_client(self):
        if STORAGE_MODE == "local":
            return
        try:
            client = boto3.client("logs", region_name=self.region)
            try:
                client.create_log_group(logGroupName=self.log_group)
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "ResourceAlreadyExistsException":
                    raise
            try:
                client.create_log_stream(
                    logGroupName=self.log_group, logStreamName=self.log_stream
                )
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "ResourceAlreadyExistsException":
                    raise
            self.client = client
            self.enabled = True
        except Exception:
            self.enabled = False

    def emit(self, record):
        if not self.enabled or not self.client:
            return
        try:
            msg = self.format(record)
            kwargs = {
                "logGroupName": self.log_group,
                "logStreamName": self.log_stream,
                "logEvents": [
                    {
                        "timestamp": int(time.time() * 1000),
                        "message": msg,
                    }
                ],
            }
            with self._lock:
                if self.sequence_token:
                    kwargs["sequenceToken"] = self.sequence_token
                try:
                    resp = self.client.put_log_events(**kwargs)
                    self.sequence_token = resp.get("nextSequenceToken")
                except ClientError as exc:
                    code = exc.response["Error"]["Code"]
                    if code in ("InvalidSequenceTokenException", "DataAlreadyAcceptedException"):
                        expected = exc.response["Error"].get("Message", "").split("sequenceToken is: ")[-1].strip()
                        if expected and expected != "null":
                            kwargs["sequenceToken"] = expected
                            resp = self.client.put_log_events(**kwargs)
                            self.sequence_token = resp.get("nextSequenceToken")
        except Exception:
            pass


def setup_logger():
    logger = logging.getLogger("capturemoments")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        formatter = logging.Formatter(
            "[%(asctime)s] %(levelname)s in %(module)s: %(message)s"
        )
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        logger.addHandler(stream_handler)

        cw_handler = CloudWatchLogsHandler(
            CLOUDWATCH_LOG_GROUP, CLOUDWATCH_LOG_STREAM, AWS_REGION
        )
        cw_handler.setFormatter(formatter)
        logger.addHandler(cw_handler)
    return logger


logger = setup_logger()


# ---------------------------------------------------------------------------
# Flask App Initialization & Custom Template Filters
# ---------------------------------------------------------------------------

app = Flask(__name__, template_folder=os.path.join(BASE_DIR, "templates"))
app.secret_key = os.environ.get(
    "FLASK_SECRET_KEY", "capturemoments-dev-secret-change-in-production"
)


@app.template_filter("inr")
def format_inr(value):
    """Format numeric amount in Indian Rupee numbering system (e.g., ₹1,25,000)."""
    try:
        num = int(round(float(value or 0)))
    except (ValueError, TypeError):
        return "₹0"
    negative = num < 0
    s = str(abs(num))
    if len(s) <= 3:
        formatted = s
    else:
        last_three = s[-3:]
        rest = s[:-3]
        parts = []
        while len(rest) > 2:
            parts.append(rest[-2:])
            rest = rest[:-2]
        if rest:
            parts.append(rest)
        formatted = ",".join(reversed(parts)) + "," + last_three
    return f"{'-' if negative else ''}₹{formatted}"


@app.template_filter("in_date")
def format_indian_date(value):
    """Convert YYYY-MM-DD (or ISO timestamp) to DD-MM-YYYY Indian date format."""
    if not value:
        return ""
    raw = str(value).strip()
    date_part = raw[:10]
    try:
        dt = datetime.strptime(date_part, "%Y-%m-%d")
        return dt.strftime("%d-%m-%Y")
    except ValueError:
        return raw


@app.template_filter("gender_symbol")
def gender_symbol(gender_value):
    """Return optional self-declared gender symbol ♂ / ♀."""
    if not gender_value:
        return ""
    g = str(gender_value).strip().lower()
    if g == "male":
        return "♂"
    if g == "female":
        return "♀"
    return ""


@app.context_processor
def inject_globals():
    return {
        "admin_contact": ADMIN_CONTACT_CONFIG,
        "indian_locations": INDIAN_LOCATIONS,
        "event_categories": EVENT_CATEGORIES,
        "photography_styles": PHOTOGRAPHY_STYLES,
        "photography_quotes": PHOTOGRAPHY_QUOTES,
        "max_shoots_per_day": MAX_CONFIRMED_SHOOTS_PER_DAY,
        "current_user": get_current_user(),
        "storage_backend": DATA_STORE.backend_label,
        "today_iso": date.today().isoformat(),
    }


# ---------------------------------------------------------------------------
# Helpers: DynamoDB Serialization, Validation & Formatting
# ---------------------------------------------------------------------------

def to_ddb(obj):
    """Recursively convert floats to Decimal for DynamoDB compatibility."""
    if isinstance(obj, float):
        return Decimal(str(round(obj, 2)))
    if isinstance(obj, dict):
        return {k: to_ddb(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [to_ddb(v) for v in obj]
    return obj


def from_ddb(obj):
    """Recursively convert DynamoDB Decimal values back to int or float."""
    if isinstance(obj, Decimal):
        if obj % 1 == 0:
            return int(obj)
        return float(obj)
    if isinstance(obj, dict):
        return {k: from_ddb(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_ddb(v) for v in obj]
    return obj


def extract_indian_mobile_digits(mobile: str):
    """Extract normalized 10-digit Indian mobile number starting 6-9, or return None."""
    if not mobile:
        return None
    cleaned = re.sub(r"[\s\-()]+", "", mobile.strip())
    if cleaned.startswith("+91"):
        digits = cleaned[3:]
    elif cleaned.startswith("91") and len(cleaned) == 12:
        digits = cleaned[2:]
    elif cleaned.startswith("0") and len(cleaned) == 11:
        digits = cleaned[1:]
    else:
        digits = cleaned

    if re.fullmatch(r"[6-9]\d{9}", digits):
        return digits
    return None


def validate_indian_mobile(mobile: str):
    """
    Validate Indian mobile numbers (+91 followed by 10 digits starting 6-9).
    Returns normalized '+91 XXXXXXXXXX' string or None if invalid.
    """
    digits = extract_indian_mobile_digits(mobile)
    return f"+91 {digits}" if digits else None


def validate_email(email: str) -> bool:
    if not email:
        return False
    return bool(re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email.strip()))


def now_iso() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def mask_email(email: str) -> str:
    """Mask an email address for UI confirmation (e.g., ro***@example.in)."""
    if not email or "@" not in email:
        return email or ""
    local, domain = email.split("@", 1)
    if len(local) <= 2:
        masked_local = local[0] + "*" * max(1, len(local) - 1)
    else:
        masked_local = local[:2] + "*" * min(5, len(local) - 2)
    return f"{masked_local}@{domain}"


# ---------------------------------------------------------------------------
# Data Layer: AWS DynamoDB + Seamless Local JSON Fallback
# ---------------------------------------------------------------------------

class CaptureMomentsDataStore:
    """
    Unified data layer backed by Amazon DynamoDB via Boto3.
    Automatically falls back to local JSON persistence when AWS credentials
    or DynamoDB tables are unavailable in local development.
    """

    PK_MAP = {
        TABLE_CUSTOMERS: "customer_id",
        TABLE_PHOTOGRAPHERS: "photographer_id",
        TABLE_BOOKINGS: "booking_id",
        TABLE_REVIEWS: "review_id",
        TABLE_ENQUIRIES: "enquiry_id",
        TABLE_ADMINS: "admin_id",
    }

    def __init__(self):
        self._lock = threading.Lock()
        self.use_aws = False
        self.ddb = None
        self.sns = None
        self.backend_label = "Local Demo Store (JSON Fallback)"
        self.sns_status = "Simulated (Configure SNS_TOPIC_ARN on AWS)"
        self._local_cache = None
        self._detect_aws()
        self._ensure_seed_data()

    def _detect_aws(self):
        if STORAGE_MODE == "local":
            logger.info("STORAGE_MODE=local; using local JSON store.")
            return
        try:
            ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
            table = ddb.Table(TABLE_PHOTOGRAPHERS)
            table.load()
            self.ddb = ddb
            self.use_aws = True
            self.backend_label = f"Amazon DynamoDB ({AWS_REGION})"
            logger.info("Connected to Amazon DynamoDB in region %s", AWS_REGION)

            if SNS_TOPIC_ARN:
                self.sns = boto3.client("sns", region_name=AWS_REGION)
                self.sns_status = f"Live Amazon SNS ({SNS_TOPIC_ARN.split(':')[-1]})"
            else:
                self.sns = boto3.client("sns", region_name=AWS_REGION)
                self.sns_status = "AWS Connected (Set SNS_TOPIC_ARN to publish)"
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            if STORAGE_MODE == "aws":
                logger.error("AWS DynamoDB connection failed in strict aws mode: %s", exc)
                raise
            logger.warning(
                "AWS DynamoDB not reachable (%s). Using local JSON fallback for seamless local execution.",
                exc.__class__.__name__,
            )
            self.use_aws = False

    def _load_local(self) -> dict:
        if self._local_cache is not None:
            return self._local_cache
        if os.path.exists(LOCAL_DATA_FILE):
            try:
                with open(LOCAL_DATA_FILE, "r", encoding="utf-8") as fh:
                    self._local_cache = json.load(fh)
                    return self._local_cache
            except Exception:
                pass
        self._local_cache = {t: [] for t in self.PK_MAP}
        self._local_cache["notifications"] = []
        return self._local_cache

    def _save_local(self):
        if self._local_cache is None:
            return
        with open(LOCAL_DATA_FILE, "w", encoding="utf-8") as fh:
            json.dump(self._local_cache, fh, indent=2, ensure_ascii=False)

    def scan_all(self, table_name: str) -> list:
        if self.use_aws:
            table = self.ddb.Table(table_name)
            items = []
            resp = table.scan()
            items.extend(resp.get("Items", []))
            while "LastEvaluatedKey" in resp:
                resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
                items.extend(resp.get("Items", []))
            return [from_ddb(item) for item in items]

        with self._lock:
            data = self._load_local()
            return [dict(item) for item in data.get(table_name, [])]

    def get_item(self, table_name: str, key_value: str):
        pk = self.PK_MAP[table_name]
        if self.use_aws:
            table = self.ddb.Table(table_name)
            resp = table.get_item(Key={pk: key_value})
            item = resp.get("Item")
            return from_ddb(item) if item else None

        with self._lock:
            data = self._load_local()
            for item in data.get(table_name, []):
                if item.get(pk) == key_value:
                    return dict(item)
            return None

    def put_item(self, table_name: str, item: dict):
        pk = self.PK_MAP[table_name]
        if self.use_aws:
            table = self.ddb.Table(table_name)
            table.put_item(Item=to_ddb(item))
            return

        with self._lock:
            data = self._load_local()
            items = data.setdefault(table_name, [])
            for idx, existing in enumerate(items):
                if existing.get(pk) == item.get(pk):
                    items[idx] = dict(item)
                    self._save_local()
                    return
            items.append(dict(item))
            self._save_local()

    def delete_item(self, table_name: str, key_value: str):
        pk = self.PK_MAP[table_name]
        if self.use_aws:
            table = self.ddb.Table(table_name)
            table.delete_item(Key={pk: key_value})
            return

        with self._lock:
            data = self._load_local()
            items = data.get(table_name, [])
            data[table_name] = [i for i in items if i.get(pk) != key_value]
            self._save_local()

    def find_by_field(self, table_name: str, field: str, value: str):
        target = str(value or "").strip().lower()
        if not target:
            return None
        for item in self.scan_all(table_name):
            if str(item.get(field, "")).strip().lower() == target:
                return item
        return None

    def find_by_mobile(self, table_name: str, mobile_raw: str):
        """Find user record by comparing normalized 10-digit Indian mobile number."""
        target_digits = extract_indian_mobile_digits(mobile_raw)
        if not target_digits:
            return None
        for item in self.scan_all(table_name):
            if extract_indian_mobile_digits(item.get("mobile", "")) == target_digits:
                return item
        return None

    def add_notification(self, recipient_id: str, title: str, message: str):
        """Record in-app notification & publish to Amazon SNS when configured."""
        notif = {
            "id": f"notif_{uuid.uuid4().hex[:10]}",
            "recipient_id": recipient_id,
            "title": title,
            "message": message,
            "created_at": now_iso(),
        }
        if not self.use_aws:
            with self._lock:
                data = self._load_local()
                notifs = data.setdefault("notifications", [])
                notifs.insert(0, notif)
                data["notifications"] = notifs[:100]
                self._save_local()

        if self.sns and SNS_TOPIC_ARN:
            try:
                self.sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=f"CaptureMoments: {title}"[:100],
                    Message=f"{title}\n\n{message}\n\nRecipient ID: {recipient_id}\nTime: {notif['created_at']}",
                )
                logger.info("Published SNS notification: %s (recipient=%s)", title, recipient_id)
            except Exception as exc:
                logger.warning("SNS publish skipped/failed: %s", exc)
        else:
            logger.info("SNS Notification [Local/Log]: %s -> %s | %s", recipient_id, title, message)

    def get_notifications(self, recipient_id: str):
        if self.use_aws:
            return []
        with self._lock:
            data = self._load_local()
            return [
                n for n in data.get("notifications", [])
                if n.get("recipient_id") == recipient_id
            ][:15]

    def _ensure_seed_data(self):
        """Populate clearly labelled demonstration records if database is empty."""
        try:
            existing_photographers = self.scan_all(TABLE_PHOTOGRAPHERS)
            existing_admins = self.scan_all(TABLE_ADMINS)
            if existing_photographers and existing_admins:
                return
        except Exception as exc:
            logger.warning("Could not inspect existing seed state: %s", exc)
            return

        logger.info("Seeding realistic Indian demonstration data for CaptureMoments...")

        if not existing_admins:
            self.put_item(
                TABLE_ADMINS,
                {
                    "admin_id": "admin_001",
                    "name": "Sriram Potnuru",
                    "email": "admin@capturemoments.in",
                    "mobile": ADMIN_CONTACT_CONFIG["mobile"],
                    "password_hash": generate_password_hash("Admin@123"),
                    "role": "admin",
                    "created_at": now_iso(),
                },
            )

        if not self.scan_all(TABLE_CUSTOMERS):
            demo_customers = [
                {
                    "customer_id": "cust_demo_01",
                    "name": "Rohan Verma",
                    "email": "rohan.verma@example.in",
                    "mobile": "+91 9849011223",
                    "city": "Hyderabad",
                    "password_hash": generate_password_hash("Demo@123"),
                    "role": "customer",
                    "is_demo": True,
                    "created_at": "2026-09-10 11:00:00",
                },
                {
                    "customer_id": "cust_demo_02",
                    "name": "Priya Nair",
                    "email": "priya.nair@example.in",
                    "mobile": "+91 9900123456",
                    "city": "Bengaluru",
                    "password_hash": generate_password_hash("Demo@123"),
                    "role": "customer",
                    "is_demo": True,
                    "created_at": "2026-09-14 15:20:00",
                },
            ]
            for c in demo_customers:
                self.put_item(TABLE_CUSTOMERS, c)

        if not existing_photographers:
            demo_photographers = [
                {
                    "photographer_id": "phot_demo_01",
                    "name": "Arjun Rao",
                    "email": "arjun.rao@capturemoments.in",
                    "mobile": "+91 9848022334",
                    "password_hash": generate_password_hash("Photo@123"),
                    "gender": "Male",
                    "location": "Hyderabad",
                    "experience_years": 12,
                    "specializations": ["Wedding", "Pre-Wedding", "Engagement"],
                    "styles": ["Candid", "Cinematic", "Traditional"],
                    "bio": "Seasoned South Indian wedding storyteller with over a decade capturing Telugu & destination celebrations across Hyderabad, Udaipur, and Goa.",
                    "price_4hr": 28000,
                    "price_9hr": 55000,
                    "portfolio_photos": [
                        {
                            "id": "pf_101",
                            "title": "Royal Mandap Varmala",
                            "category": "Wedding",
                            "url": "https://images.unsplash.com/photo-1583939003579-730e3918a45a?auto=format&fit=crop&w=900&q=80",
                        },
                        {
                            "id": "pf_102",
                            "title": "Golden Hour Couple Portrait",
                            "category": "Pre-Wedding",
                            "url": "https://images.unsplash.com/photo-1519741497674-611481863552?auto=format&fit=crop&w=900&q=80",
                        },
                        {
                            "id": "pf_103",
                            "title": "Haldi Morning Joy",
                            "category": "Wedding",
                            "url": "https://images.unsplash.com/photo-1604017011826-d3b4c23f8914?auto=format&fit=crop&w=900&q=80",
                        },
                    ],
                    "previous_works": [
                        {
                            "id": "pw_101",
                            "title": "Anjali & Karthik Grand Wedding",
                            "location": "Taj Falaknuma Palace, Hyderabad",
                            "event_date": "2026-10-18",
                            "description": "Two-day traditional Telugu wedding with 450 guests, covered from Pellikuthuru to Reception.",
                            "image_url": "https://images.unsplash.com/photo-1583939003579-730e3918a45a?auto=format&fit=crop&w=800&q=80",
                        },
                        {
                            "id": "pw_102",
                            "title": "Sunset Lakeside Pre-Wedding",
                            "location": "Durgam Cheruvu, Hyderabad",
                            "event_date": "2026-11-04",
                            "description": "Editorial couple session timed around dusk silhouettes and warm heritage tones.",
                            "image_url": "https://images.unsplash.com/photo-1511285560929-80b456fea0bc?auto=format&fit=crop&w=800&q=80",
                        },
                    ],
                    "unavailable_dates": [],
                    "avg_rating": 4.9,
                    "review_count": 2,
                    "role": "photographer",
                    "is_active": True,
                    "is_demo": True,
                    "created_at": "2026-08-01 10:00:00",
                },
                {
                    "photographer_id": "phot_demo_02",
                    "name": "Meera Krishnan",
                    "email": "meera.krishnan@capturemoments.in",
                    "mobile": "+91 9840133445",
                    "password_hash": generate_password_hash("Photo@123"),
                    "gender": "Female",
                    "location": "Chennai",
                    "experience_years": 10,
                    "specializations": ["Wedding", "Engagement", "Portrait"],
                    "styles": ["Traditional", "Editorial", "Candid"],
                    "bio": "Fine-art portrait & Muhurtham specialist known for soft natural light, heirloom framing, and calm presence during sacred ceremonies.",
                    "price_4hr": 24000,
                    "price_9hr": 48000,
                    "portfolio_photos": [
                        {
                            "id": "pf_201",
                            "title": "Kanjeevaram Bridal Grace",
                            "category": "Portrait",
                            "url": "https://images.unsplash.com/photo-1610173827002-62c0f1f05d04?auto=format&fit=crop&w=900&q=80",
                        },
                        {
                            "id": "pf_202",
                            "title": "Temple Courtyard Muhurtham",
                            "category": "Wedding",
                            "url": "https://images.unsplash.com/photo-1591604466107-ec97de577aff?auto=format&fit=crop&w=900&q=80",
                        },
                        {
                            "id": "pf_203",
                            "title": "Ring Exchange Detail",
                            "category": "Engagement",
                            "url": "https://images.unsplash.com/photo-1515934751635-c81c6bc9a2d8?auto=format&fit=crop&w=900&q=80",
                        },
                    ],
                    "previous_works": [
                        {
                            "id": "pw_201",
                            "title": "Divya & Siddharth Iyer Muhurtham",
                            "location": "Mylapore, Chennai",
                            "event_date": "2026-10-25",
                            "description": "Intimate dawn ceremony highlighting silk textures, jasmine garlands, and family emotions.",
                            "image_url": "https://images.unsplash.com/photo-1610173827002-62c0f1f05d04?auto=format&fit=crop&w=800&q=80",
                        }
                    ],
                    "unavailable_dates": [],
                    "avg_rating": 4.8,
                    "review_count": 1,
                    "role": "photographer",
                    "is_active": True,
                    "is_demo": True,
                    "created_at": "2026-08-03 09:30:00",
                },
                {
                    "photographer_id": "phot_demo_03",
                    "name": "Vikramaditya Deshmukh",
                    "email": "vikram.deshmukh@capturemoments.in",
                    "mobile": "+91 9820444556",
                    "password_hash": generate_password_hash("Photo@123"),
                    "gender": "Male",
                    "location": "Mumbai",
                    "experience_years": 9,
                    "specializations": ["Fashion", "Product Photography", "Events"],
                    "styles": ["Editorial", "Commercial", "Cinematic"],
                    "bio": "Studio & editorial photographer crafting clean luxury campaigns for D2C Indian labels, jewellery houses, and corporate galas in Mumbai.",
                    "price_4hr": 30000,
                    "price_9hr": 60000,
                    "portfolio_photos": [
                        {
                            "id": "pf_301",
                            "title": "Couture Studio Lookbook",
                            "category": "Fashion",
                            "url": "https://images.unsplash.com/photo-1509631179647-0177331693ae?auto=format&fit=crop&w=900&q=80",
                        },
                        {
                            "id": "pf_302",
                            "title": "Artisanal Perfume Flatlay",
                            "category": "Product Photography",
                            "url": "https://images.unsplash.com/photo-1523275335684-37898b6baf30?auto=format&fit=crop&w=900&q=80",
                        },
                        {
                            "id": "pf_303",
                            "title": "Bandra Evening Gala",
                            "category": "Events",
                            "url": "https://images.unsplash.com/photo-1511578314322-379afb476865?auto=format&fit=crop&w=900&q=80",
                        },
                    ],
                    "previous_works": [
                        {
                            "id": "pw_301",
                            "title": "Zari & Silk Autumn Campaign",
                            "location": "Kala Ghoda Studio, Mumbai",
                            "event_date": "2026-11-12",
                            "description": "Full-day 9-hour editorial and e-commerce shoot featuring 18 couture ensembles.",
                            "image_url": "https://images.unsplash.com/photo-1509631179647-0177331693ae?auto=format&fit=crop&w=800&q=80",
                        }
                    ],
                    "unavailable_dates": [],
                    "avg_rating": 4.7,
                    "review_count": 1,
                    "role": "photographer",
                    "is_active": True,
                    "is_demo": True,
                    "created_at": "2026-08-08 14:15:00",
                },
                {
                    "photographer_id": "phot_demo_04",
                    "name": "Ananya Sharma",
                    "email": "ananya.sharma@capturemoments.in",
                    "mobile": "+91 9901555667",
                    "password_hash": generate_password_hash("Photo@123"),
                    "gender": "Female",
                    "location": "Bengaluru",
                    "experience_years": 7,
                    "specializations": ["Pre-Wedding", "Portrait", "Birthday"],
                    "styles": ["Candid", "Lifestyle", "Documentary"],
                    "bio": "Natural-light storyteller in Bengaluru capturing authentic family milestones, children's birthdays, and dreamy botanical couple sessions.",
                    "price_4hr": 18000,
                    "price_9hr": 35000,
                    "portfolio_photos": [
                        {
                            "id": "pf_401",
                            "title": "Cubbon Park Morning Walk",
                            "category": "Pre-Wedding",
                            "url": "https://images.unsplash.com/photo-1522673607200-164d1b6ce486?auto=format&fit=crop&w=900&q=80",
                        },
                        {
                            "id": "pf_402",
                            "title": "First Birthday Celebration",
                            "category": "Birthday",
                            "url": "https://images.unsplash.com/photo-1530103862676-de8c9debad1d?auto=format&fit=crop&w=900&q=80",
                        },
                        {
                            "id": "pf_403",
                            "title": "Warm Studio Portrait",
                            "category": "Portrait",
                            "url": "https://images.unsplash.com/photo-1534528741775-53994a69daeb?auto=format&fit=crop&w=900&q=80",
                        },
                    ],
                    "previous_works": [
                        {
                            "id": "pw_401",
                            "title": "Aarav's First Birthday Brunch",
                            "location": "Indiranagar, Bengaluru",
                            "event_date": "2026-11-20",
                            "description": "4-hour candid celebration with grandparents, cake smash, and outdoor portraits.",
                            "image_url": "https://images.unsplash.com/photo-1530103862676-de8c9debad1d?auto=format&fit=crop&w=800&q=80",
                        }
                    ],
                    "unavailable_dates": [],
                    "avg_rating": 4.9,
                    "review_count": 1,
                    "role": "photographer",
                    "is_active": True,
                    "is_demo": True,
                    "created_at": "2026-08-15 11:45:00",
                },
                {
                    "photographer_id": "phot_demo_05",
                    "name": "Karthikeya Reddy",
                    "email": "karthikeya.reddy@capturemoments.in",
                    "mobile": "+91 9848666778",
                    "password_hash": generate_password_hash("Photo@123"),
                    "gender": "Male",
                    "location": "Vijayawada",
                    "experience_years": 6,
                    "specializations": ["Wedding", "Engagement", "Events"],
                    "styles": ["Traditional", "Candid", "Cinematic"],
                    "bio": "Dedicated coastal Andhra wedding & engagement photographer delivering vibrant, timeless albums across Vijayawada, Guntur, and Amaravati.",
                    "price_4hr": 16000,
                    "price_9hr": 32000,
                    "portfolio_photos": [
                        {
                            "id": "pf_501",
                            "title": "Sangeet Night Lights",
                            "category": "Events",
                            "url": "https://images.unsplash.com/photo-1469371670807-013ccf25f16a?auto=format&fit=crop&w=900&q=80",
                        },
                        {
                            "id": "pf_502",
                            "title": "Engagement Ceremony",
                            "category": "Engagement",
                            "url": "https://images.unsplash.com/photo-1529636798458-92182e662485?auto=format&fit=crop&w=900&q=80",
                        },
                    ],
                    "previous_works": [
                        {
                            "id": "pw_501",
                            "title": "Krishna Riverfront Engagement",
                            "location": "Vijayawada, Andhra Pradesh",
                            "event_date": "2026-10-30",
                            "description": "Evening engagement ceremony with traditional floral backdrop and family group portraits.",
                            "image_url": "https://images.unsplash.com/photo-1529636798458-92182e662485?auto=format&fit=crop&w=800&q=80",
                        }
                    ],
                    "unavailable_dates": [],
                    "avg_rating": 4.6,
                    "review_count": 1,
                    "role": "photographer",
                    "is_active": True,
                    "is_demo": True,
                    "created_at": "2026-08-22 16:00:00",
                },
                {
                    "photographer_id": "phot_demo_06",
                    "name": "Lakshmi Narayana",
                    "email": "lakshmi.narayana@capturemoments.in",
                    "mobile": "+91 9440777889",
                    "password_hash": generate_password_hash("Photo@123"),
                    "gender": "Male",
                    "location": "Tirupati",
                    "experience_years": 5,
                    "specializations": ["Wedding", "Birthday", "Events"],
                    "styles": ["Traditional", "Documentary"],
                    "bio": "Specializing in Tirumala & Tirupati auspicious weddings, naming ceremonies, and family gatherings with heartfelt attention to ritual detail.",
                    "price_4hr": 14000,
                    "price_9hr": 27000,
                    "portfolio_photos": [
                        {
                            "id": "pf_601",
                            "title": "Sacred Wedding Blessings",
                            "category": "Wedding",
                            "url": "https://images.unsplash.com/photo-1544078751-58fee2d8a03b?auto=format&fit=crop&w=900&q=80",
                        },
                        {
                            "id": "pf_602",
                            "title": "Family Naming Ceremony",
                            "category": "Events",
                            "url": "https://images.unsplash.com/photo-1511795409834-ef04bbd61622?auto=format&fit=crop&w=900&q=80",
                        },
                    ],
                    "previous_works": [
                        {
                            "id": "pw_601",
                            "title": "Tiruchanoor Temple Wedding",
                            "location": "Tirupati, Andhra Pradesh",
                            "event_date": "2026-11-08",
                            "description": "Morning traditional ceremony and family banquet portrait coverage.",
                            "image_url": "https://images.unsplash.com/photo-1544078751-58fee2d8a03b?auto=format&fit=crop&w=800&q=80",
                        }
                    ],
                    "unavailable_dates": [],
                    "avg_rating": 4.5,
                    "review_count": 1,
                    "role": "photographer",
                    "is_active": True,
                    "is_demo": True,
                    "created_at": "2026-09-01 08:30:00",
                },
            ]
            for p in demo_photographers:
                self.put_item(TABLE_PHOTOGRAPHERS, p)

        if not self.scan_all(TABLE_BOOKINGS):
            demo_bookings = [
                {
                    "booking_id": "book_demo_01",
                    "customer_id": "cust_demo_01",
                    "customer_name": "Rohan Verma",
                    "customer_email": "rohan.verma@example.in",
                    "customer_mobile": "+91 9849011223",
                    "photographer_id": "phot_demo_01",
                    "photographer_name": "Arjun Rao",
                    "photographer_email": "arjun.rao@capturemoments.in",
                    "event_category": "Pre-Wedding",
                    "photography_style": "Candid",
                    "event_location": "Hyderabad",
                    "event_date": "2026-11-15",
                    "duration_hours": 4,
                    "package_price": 28000,
                    "notes": "Sunrise couple session near Golconda Heritage Park.",
                    "status": "Completed",
                    "reviewed": True,
                    "is_demo": True,
                    "created_at": "2026-10-20 12:00:00",
                    "updated_at": "2026-11-16 10:00:00",
                },
                {
                    "booking_id": "book_demo_02",
                    "customer_id": "cust_demo_02",
                    "customer_name": "Priya Nair",
                    "customer_email": "priya.nair@example.in",
                    "customer_mobile": "+91 9900123456",
                    "photographer_id": "phot_demo_04",
                    "photographer_name": "Ananya Sharma",
                    "photographer_email": "ananya.sharma@capturemoments.in",
                    "event_category": "Birthday",
                    "photography_style": "Lifestyle",
                    "event_location": "Bengaluru",
                    "event_date": "2026-11-28",
                    "duration_hours": 4,
                    "package_price": 18000,
                    "notes": "Family terrace celebration at Indiranagar.",
                    "status": "Completed",
                    "reviewed": False,
                    "is_demo": True,
                    "created_at": "2026-11-05 14:30:00",
                    "updated_at": "2026-11-29 09:15:00",
                },
                {
                    "booking_id": "book_demo_03",
                    "customer_id": "cust_demo_01",
                    "customer_name": "Rohan Verma",
                    "customer_email": "rohan.verma@example.in",
                    "customer_mobile": "+91 9849011223",
                    "photographer_id": "phot_demo_01",
                    "photographer_name": "Arjun Rao",
                    "photographer_email": "arjun.rao@capturemoments.in",
                    "event_category": "Wedding",
                    "photography_style": "Cinematic",
                    "event_location": "Hyderabad",
                    "event_date": "2027-01-24",
                    "duration_hours": 9,
                    "package_price": 55000,
                    "notes": "Full-day wedding reception coverage at Jubilee Hills.",
                    "status": "Confirmed",
                    "reviewed": False,
                    "is_demo": True,
                    "created_at": "2026-12-10 17:10:00",
                    "updated_at": "2026-12-11 09:40:00",
                },
                {
                    "booking_id": "book_demo_04",
                    "customer_id": "cust_demo_02",
                    "customer_name": "Priya Nair",
                    "customer_email": "priya.nair@example.in",
                    "customer_mobile": "+91 9900123456",
                    "photographer_id": "phot_demo_02",
                    "photographer_name": "Meera Krishnan",
                    "photographer_email": "meera.krishnan@capturemoments.in",
                    "event_category": "Engagement",
                    "photography_style": "Traditional",
                    "event_location": "Chennai",
                    "event_date": "2027-02-14",
                    "duration_hours": 4,
                    "package_price": 24000,
                    "notes": "Morning ring ceremony & family portraits.",
                    "status": "Pending",
                    "reviewed": False,
                    "is_demo": True,
                    "created_at": "2026-12-15 11:25:00",
                    "updated_at": "2026-12-15 11:25:00",
                },
            ]
            for b in demo_bookings:
                self.put_item(TABLE_BOOKINGS, b)

        if not self.scan_all(TABLE_REVIEWS):
            demo_reviews = [
                {
                    "review_id": "rev_demo_01",
                    "booking_id": "book_demo_01",
                    "photographer_id": "phot_demo_01",
                    "customer_id": "cust_demo_01",
                    "customer_name": "Rohan Verma",
                    "rating": 5,
                    "comment": "Arjun made us feel completely comfortable at sunrise. Every candid frame looks like cinema.",
                    "review_date": "2026-11-18",
                    "status": "Approved",
                    "is_demo": True,
                    "created_at": "2026-11-18 16:00:00",
                },
                {
                    "review_id": "rev_demo_02",
                    "booking_id": "book_demo_seed_02",
                    "photographer_id": "phot_demo_01",
                    "customer_id": "cust_demo_02",
                    "customer_name": "Priya Nair",
                    "rating": 5,
                    "comment": "Punctual, calm, and delivered edited photographs ahead of schedule. Highly recommended for weddings.",
                    "review_date": "2026-10-12",
                    "status": "Approved",
                    "is_demo": True,
                    "created_at": "2026-10-12 19:10:00",
                },
                {
                    "review_id": "rev_demo_03",
                    "booking_id": "book_demo_seed_03",
                    "photographer_id": "phot_demo_02",
                    "customer_id": "cust_demo_02",
                    "customer_name": "Priya Nair",
                    "rating": 5,
                    "comment": "Meera captured our family rituals with remarkable grace and natural warm tones.",
                    "review_date": "2026-10-29",
                    "status": "Approved",
                    "is_demo": True,
                    "created_at": "2026-10-29 14:00:00",
                },
                {
                    "review_id": "rev_demo_04",
                    "booking_id": "book_demo_seed_04",
                    "photographer_id": "phot_demo_03",
                    "customer_id": "cust_demo_01",
                    "customer_name": "Rohan Verma",
                    "rating": 5,
                    "comment": "Exceptional studio lighting and sharp editorial product shots for our brand launch.",
                    "review_date": "2026-11-14",
                    "status": "Approved",
                    "is_demo": True,
                    "created_at": "2026-11-14 18:30:00",
                },
                {
                    "review_id": "rev_demo_05",
                    "booking_id": "book_demo_seed_05",
                    "photographer_id": "phot_demo_04",
                    "customer_id": "cust_demo_02",
                    "customer_name": "Priya Nair",
                    "rating": 5,
                    "comment": "Ananya was wonderful with kids and captured genuine laughter throughout our afternoon.",
                    "review_date": "2026-11-22",
                    "status": "Approved",
                    "is_demo": True,
                    "created_at": "2026-11-22 20:00:00",
                },
                {
                    "review_id": "rev_demo_06",
                    "booking_id": "book_demo_seed_06",
                    "photographer_id": "phot_demo_05",
                    "customer_id": "cust_demo_01",
                    "customer_name": "Rohan Verma",
                    "rating": 5,
                    "comment": "Great coverage of our Vijayawada engagement ceremony and prompt gallery delivery.",
                    "review_date": "2026-11-02",
                    "status": "Approved",
                    "is_demo": True,
                    "created_at": "2026-11-02 12:15:00",
                },
                {
                    "review_id": "rev_demo_07",
                    "booking_id": "book_demo_seed_07",
                    "photographer_id": "phot_demo_06",
                    "customer_id": "cust_demo_01",
                    "customer_name": "Rohan Verma",
                    "rating": 4,
                    "comment": "Respectful of temple customs in Tirupati and delivered lovely family portraits.",
                    "review_date": "2026-11-10",
                    "status": "Approved",
                    "is_demo": True,
                    "created_at": "2026-11-10 17:45:00",
                },
            ]
            for r in demo_reviews:
                self.put_item(TABLE_REVIEWS, r)

        if not self.scan_all(TABLE_ENQUIRIES):
            self.put_item(
                TABLE_ENQUIRIES,
                {
                    "enquiry_id": "enq_demo_01",
                    "name": "Kavya Menon",
                    "email": "kavya.menon@example.in",
                    "role": "Customer",
                    "subject": "Destination Wedding Enquiry - Hyderabad",
                    "message": "Looking to coordinate two photographers for a 3-day celebration in February.",
                    "status": "New",
                    "is_demo": True,
                    "created_at": "2026-12-14 10:30:00",
                },
            )


DATA_STORE = CaptureMomentsDataStore()


# ---------------------------------------------------------------------------
# Business Logic Helpers & OTP Email Delivery
# ---------------------------------------------------------------------------

def get_current_user():
    user_id = session.get("user_id")
    role = session.get("user_role")
    cfg = ROLE_CONFIG.get(role)
    if not user_id or not cfg:
        return None
    return DATA_STORE.get_item(cfg["table"], user_id)


def login_required(roles=None):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = get_current_user()
            if not user:
                flash("Please sign in to access that page.", "warning")
                return redirect(url_for("login", next=request.path))
            if roles and session.get("user_role") not in roles:
                flash("You do not have permission to view that dashboard.", "danger")
                return redirect(url_for("index"))
            return fn(*args, **kwargs)
        return wrapper
    return decorator


def send_otp_email(to_email: str, user_name: str, role_label: str, otp_code: str) -> tuple:
    """
    Send 6-digit password reset OTP to the registered email address.
    Uses SMTP (when configured) or Amazon SES (when SES_SENDER_EMAIL is set),
    otherwise logs cleanly and returns 'demo' mode for local/college demos.
    Returns (success: bool, delivery_mode: 'smtp' | 'ses' | 'demo').
    """
    subject = "CaptureMoments — Password Reset OTP"
    body = (
        f"Hello {user_name},\n\n"
        f"We received a password reset request for your CaptureMoments {role_label} account.\n\n"
        f"Your One-Time Password (OTP) is: {otp_code}\n\n"
        f"This OTP is valid for {OTP_EXPIRY_MINUTES} minutes. Do not share it with anyone.\n"
        f"If you did not request a password reset, you can safely ignore this email.\n\n"
        f"Warm regards,\nCaptureMoments Support ({ADMIN_CONTACT_CONFIG['email']})"
    )

    # 1. Try SMTP if configured
    if SMTP_HOST and SMTP_USER and SMTP_PASSWORD:
        try:
            msg = EmailMessage()
            msg["Subject"] = subject
            msg["From"] = SMTP_FROM
            msg["To"] = to_email
            msg.set_content(body)
            with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as server:
                server.starttls()
                server.login(SMTP_USER, SMTP_PASSWORD)
                server.send_message(msg)
            logger.info("Sent OTP email via SMTP to %s (%s)", to_email, role_label)
            return True, "smtp"
        except Exception as exc:
            logger.error("SMTP OTP email delivery failed: %s", exc)

    # 2. Try Amazon SES if configured
    if SES_SENDER_EMAIL and STORAGE_MODE != "local":
        try:
            ses = boto3.client("ses", region_name=AWS_REGION)
            ses.send_email(
                Source=SES_SENDER_EMAIL,
                Destination={"ToAddresses": [to_email]},
                Message={
                    "Subject": {"Data": subject, "Charset": "UTF-8"},
                    "Body": {"Text": {"Data": body, "Charset": "UTF-8"}},
                },
            )
            logger.info("Sent OTP email via Amazon SES to %s (%s)", to_email, role_label)
            return True, "ses"
        except Exception as exc:
            logger.warning("Amazon SES OTP delivery failed/skipped: %s", exc)

    # 3. Local / Console Demo Fallback (when SMTP/SES isn't configured)
    logger.info(
        "OTP Email [Demo Mode - Configure SMTP or SES_SENDER_EMAIL for live inbox delivery] -> %s (%s): OTP=%s",
        to_email,
        role_label,
        otp_code,
    )
    return True, "demo"


def get_confirmed_shoots_count(photographer_id: str, event_date: str) -> int:
    """Count Confirmed/Completed bookings on a date. Cancelled & Rejected do not consume capacity."""
    if not event_date:
        return 0
    bookings = DATA_STORE.scan_all(TABLE_BOOKINGS)
    return sum(
        1
        for b in bookings
        if b.get("photographer_id") == photographer_id
        and b.get("event_date") == event_date
        and b.get("status") in ("Confirmed", "Completed")
    )


def get_date_availability_map(photographer_id: str, unavailable_dates: list) -> dict:
    """Return per-date booking count and availability summary for a photographer."""
    bookings = DATA_STORE.scan_all(TABLE_BOOKINGS)
    counts = {}
    for b in bookings:
        if b.get("photographer_id") == photographer_id and b.get("status") in ("Confirmed", "Completed"):
            d = b.get("event_date")
            if d:
                counts[d] = counts.get(d, 0) + 1
    result = {}
    for d, cnt in counts.items():
        result[d] = {
            "confirmed": cnt,
            "remaining": max(0, MAX_CONFIRMED_SHOOTS_PER_DAY - cnt),
            "is_full": cnt >= MAX_CONFIRMED_SHOOTS_PER_DAY,
            "blocked": d in (unavailable_dates or []),
        }
    for d in unavailable_dates or []:
        if d not in result:
            result[d] = {
                "confirmed": 0,
                "remaining": 0,
                "is_full": True,
                "blocked": True,
            }
    return result


def is_photographer_available_on(photographer: dict, event_date: str) -> bool:
    if not event_date:
        return True
    if event_date in (photographer.get("unavailable_dates") or []):
        return False
    return get_confirmed_shoots_count(photographer["photographer_id"], event_date) < MAX_CONFIRMED_SHOOTS_PER_DAY


def recalculate_photographer_rating(photographer_id: str):
    """Automatically compute average rating and count from Approved reviews."""
    photographer = DATA_STORE.get_item(TABLE_PHOTOGRAPHERS, photographer_id)
    if not photographer:
        return
    reviews = [
        r for r in DATA_STORE.scan_all(TABLE_REVIEWS)
        if r.get("photographer_id") == photographer_id and r.get("status", "Approved") == "Approved"
    ]
    if reviews:
        avg = round(sum(float(r.get("rating", 0)) for r in reviews) / len(reviews), 1)
    else:
        avg = 0.0
    photographer["avg_rating"] = avg
    photographer["review_count"] = len(reviews)
    DATA_STORE.put_item(TABLE_PHOTOGRAPHERS, photographer)


def get_approved_reviews_for(photographer_id: str) -> list:
    reviews = [
        r for r in DATA_STORE.scan_all(TABLE_REVIEWS)
        if r.get("photographer_id") == photographer_id and r.get("status", "Approved") == "Approved"
    ]
    reviews.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return reviews


# ---------------------------------------------------------------------------
# Public Routes: Homepage, Discovery, Comparison, Profile, Contact
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    all_photographers = [
        p for p in DATA_STORE.scan_all(TABLE_PHOTOGRAPHERS) if p.get("is_active", True)
    ]

    most_experienced = sorted(
        all_photographers,
        key=lambda p: (int(p.get("experience_years", 0)), float(p.get("avg_rating", 0))),
        reverse=True,
    )[:3]

    filters = {
        "location": request.args.get("location", "").strip(),
        "category": request.args.get("category", "").strip(),
        "style": request.args.get("style", "").strip(),
        "event_date": request.args.get("event_date", "").strip(),
        "duration": request.args.get("duration", "").strip(),
        "budget": request.args.get("budget", "").strip(),
        "min_experience": request.args.get("min_experience", "").strip(),
        "min_rating": request.args.get("min_rating", "").strip(),
        "q": request.args.get("q", "").strip(),
    }

    has_active_filters = any(v for v in filters.values())
    filtered = list(all_photographers)

    if filters["q"]:
        q_low = filters["q"].lower()
        filtered = [
            p for p in filtered
            if q_low in p.get("name", "").lower()
            or q_low in p.get("location", "").lower()
            or any(q_low in s.lower() for s in p.get("specializations", []))
            or any(q_low in st.lower() for st in p.get("styles", []))
        ]

    if filters["location"]:
        filtered = [
            p for p in filtered
            if p.get("location", "").lower() == filters["location"].lower()
        ]

    if filters["category"]:
        filtered = [
            p for p in filtered
            if filters["category"] in (p.get("specializations") or [])
        ]

    if filters["style"]:
        filtered = [
            p for p in filtered
            if filters["style"] in (p.get("styles") or [])
        ]

    if filters["event_date"]:
        filtered = [
            p for p in filtered
            if is_photographer_available_on(p, filters["event_date"])
        ]

    if filters["budget"]:
        price_field = "price_9hr" if filters["duration"] == "9" else "price_4hr"
        if filters["budget"] == "under_20k":
            filtered = [p for p in filtered if int(p.get(price_field, 0)) <= 20000]
        elif filters["budget"] == "20k_40k":
            filtered = [p for p in filtered if 20000 <= int(p.get(price_field, 0)) <= 40000]
        elif filters["budget"] == "40k_60k":
            filtered = [p for p in filtered if 40000 <= int(p.get(price_field, 0)) <= 60000]
        elif filters["budget"] == "above_60k":
            filtered = [p for p in filtered if int(p.get(price_field, 0)) >= 60000]
        else:
            try:
                max_b = int(filters["budget"])
                filtered = [p for p in filtered if int(p.get(price_field, 0)) <= max_b]
            except ValueError:
                pass

    if filters["min_experience"]:
        try:
            min_exp = int(filters["min_experience"])
            filtered = [p for p in filtered if int(p.get("experience_years", 0)) >= min_exp]
        except ValueError:
            pass

    if filters["min_rating"]:
        try:
            min_rat = float(filters["min_rating"])
            filtered = [p for p in filtered if float(p.get("avg_rating", 0)) >= min_rat]
        except ValueError:
            pass

    filtered.sort(
        key=lambda p: (int(p.get("experience_years", 0)), float(p.get("avg_rating", 0))),
        reverse=True,
    )

    sample_gallery = []
    for p in most_experienced + all_photographers:
        for photo in p.get("portfolio_photos", [])[:2]:
            if len(sample_gallery) < 8 and not any(g["url"] == photo["url"] for g in sample_gallery):
                sample_gallery.append(
                    {
                        "title": photo.get("title", "Portfolio Moment"),
                        "category": photo.get("category", "Photography"),
                        "url": photo.get("url"),
                        "photographer_name": p.get("name"),
                        "photographer_id": p.get("photographer_id"),
                        "location": p.get("location"),
                    }
                )

    approved_reviews = [
        r for r in DATA_STORE.scan_all(TABLE_REVIEWS)
        if r.get("status", "Approved") == "Approved"
    ]
    approved_reviews.sort(key=lambda r: r.get("created_at", ""), reverse=True)
    photographer_names = {p["photographer_id"]: p["name"] for p in all_photographers}
    testimonials = []
    for r in approved_reviews[:4]:
        item = dict(r)
        item["photographer_name"] = photographer_names.get(r.get("photographer_id"), "Photographer")
        testimonials.append(item)

    return render_template(
        "index.html",
        most_experienced=most_experienced,
        photographers=filtered,
        total_photographers=len(all_photographers),
        filters=filters,
        has_active_filters=has_active_filters,
        sample_gallery=sample_gallery,
        testimonials=testimonials,
    )


@app.route("/compare")
def compare_photographers():
    ids = request.args.getlist("ids")
    if not ids:
        raw_ids = request.args.get("ids_csv", "")
        ids = [i.strip() for i in raw_ids.split(",") if i.strip()]

    all_photographers = [
        p for p in DATA_STORE.scan_all(TABLE_PHOTOGRAPHERS) if p.get("is_active", True)
    ]
    selected = []
    for pid in ids[:3]:
        p = DATA_STORE.get_item(TABLE_PHOTOGRAPHERS, pid)
        if p and p.get("is_active", True):
            selected.append(p)

    if not selected:
        selected = sorted(
            all_photographers,
            key=lambda p: int(p.get("experience_years", 0)),
            reverse=True,
        )[:3]

    check_date = request.args.get("date", date.today().isoformat()).strip()
    availability_info = {}
    for p in selected:
        pid = p["photographer_id"]
        confirmed = get_confirmed_shoots_count(pid, check_date)
        blocked = check_date in (p.get("unavailable_dates") or [])
        availability_info[pid] = {
            "confirmed": confirmed,
            "remaining": 0 if blocked else max(0, MAX_CONFIRMED_SHOOTS_PER_DAY - confirmed),
            "available": (not blocked) and (confirmed < MAX_CONFIRMED_SHOOTS_PER_DAY),
            "blocked": blocked,
        }

    return render_template(
        "compare.html",
        selected=selected,
        all_photographers=all_photographers,
        check_date=check_date,
        availability_info=availability_info,
    )


@app.route("/photographer/<photographer_id>")
def photographer_profile(photographer_id):
    photographer = DATA_STORE.get_item(TABLE_PHOTOGRAPHERS, photographer_id)
    if not photographer or not photographer.get("is_active", True):
        flash("Photographer profile not found.", "warning")
        return redirect(url_for("index"))

    reviews = get_approved_reviews_for(photographer_id)
    check_date = request.args.get("check_date", date.today().isoformat()).strip()
    confirmed_on_date = get_confirmed_shoots_count(photographer_id, check_date)
    is_blocked_on_date = check_date in (photographer.get("unavailable_dates") or [])
    date_fully_booked = is_blocked_on_date or (confirmed_on_date >= MAX_CONFIRMED_SHOOTS_PER_DAY)

    availability_map = get_date_availability_map(
        photographer_id, photographer.get("unavailable_dates", [])
    )

    eligible_bookings = []
    user = get_current_user()
    if user and session.get("user_role") == "customer":
        cid = user["customer_id"]
        existing_review_booking_ids = {
            r.get("booking_id") for r in DATA_STORE.scan_all(TABLE_REVIEWS)
        }
        for b in DATA_STORE.scan_all(TABLE_BOOKINGS):
            if (
                b.get("customer_id") == cid
                and b.get("photographer_id") == photographer_id
                and b.get("status") == "Completed"
                and not b.get("reviewed", False)
                and b.get("booking_id") not in existing_review_booking_ids
            ):
                eligible_bookings.append(b)

    return render_template(
        "photographer_profile.html",
        photographer=photographer,
        reviews=reviews,
        check_date=check_date,
        confirmed_on_date=confirmed_on_date,
        is_blocked_on_date=is_blocked_on_date,
        date_fully_booked=date_fully_booked,
        availability_map=availability_map,
        eligible_bookings=eligible_bookings,
    )


@app.route("/photographer/<photographer_id>/book", methods=["POST"])
@login_required(roles=["customer"])
def create_booking(photographer_id):
    customer = get_current_user()
    photographer = DATA_STORE.get_item(TABLE_PHOTOGRAPHERS, photographer_id)
    if not photographer or not photographer.get("is_active", True):
        flash("Selected photographer is not available.", "danger")
        return redirect(url_for("index"))

    event_category = request.form.get("event_category", "").strip()
    photography_style = request.form.get("photography_style", "").strip()
    event_location = request.form.get("event_location", "").strip()
    event_date = request.form.get("event_date", "").strip()
    duration_raw = request.form.get("duration_hours", "4").strip()
    notes = request.form.get("notes", "").strip()

    if not event_category or not event_date or not event_location:
        flash("Please select an event category, event location, and required date.", "warning")
        return redirect(url_for("photographer_profile", photographer_id=photographer_id))

    if duration_raw not in ("4", "9"):
        flash("Please choose either a 4-hour or 9-hour package.", "warning")
        return redirect(url_for("photographer_profile", photographer_id=photographer_id))

    duration_hours = int(duration_raw)

    if event_date in (photographer.get("unavailable_dates") or []):
        flash(
            f"{photographer['name']} has marked {format_indian_date(event_date)} as unavailable.",
            "danger",
        )
        return redirect(
            url_for("photographer_profile", photographer_id=photographer_id, check_date=event_date)
        )

    confirmed_count = get_confirmed_shoots_count(photographer_id, event_date)
    if confirmed_count >= MAX_CONFIRMED_SHOOTS_PER_DAY:
        flash(
            f"{format_indian_date(event_date)} is fully booked ({MAX_CONFIRMED_SHOOTS_PER_DAY}/{MAX_CONFIRMED_SHOOTS_PER_DAY} confirmed shoots reached). Please choose another date.",
            "danger",
        )
        return redirect(
            url_for("photographer_profile", photographer_id=photographer_id, check_date=event_date)
        )

    package_price = int(
        photographer.get("price_9hr", 0) if duration_hours == 9 else photographer.get("price_4hr", 0)
    )

    booking = {
        "booking_id": f"book_{uuid.uuid4().hex[:10]}",
        "customer_id": customer["customer_id"],
        "customer_name": customer["name"],
        "customer_email": customer.get("email", ""),
        "customer_mobile": customer["mobile"],
        "photographer_id": photographer_id,
        "photographer_name": photographer["name"],
        "photographer_email": photographer["email"],
        "event_category": event_category,
        "photography_style": photography_style or (photographer.get("styles") or ["Candid"])[0],
        "event_location": event_location,
        "event_date": event_date,
        "duration_hours": duration_hours,
        "package_price": package_price,
        "notes": notes,
        "status": "Pending",
        "reviewed": False,
        "is_demo": False,
        "created_at": now_iso(),
        "updated_at": now_iso(),
    }

    DATA_STORE.put_item(TABLE_BOOKINGS, booking)
    logger.info(
        "Booking created: %s | customer=%s -> photographer=%s on %s (%sh)",
        booking["booking_id"],
        customer["customer_id"],
        photographer_id,
        event_date,
        duration_hours,
    )

    DATA_STORE.add_notification(
        photographer_id,
        "New Booking Request",
        f"{customer['name']} ({customer['mobile']}) requested a {duration_hours}-hour {event_category} shoot in {event_location} on {format_indian_date(event_date)} ({format_inr(package_price)}).",
    )
    DATA_STORE.add_notification(
        customer["customer_id"],
        "Booking Request Submitted",
        f"Your booking request with {photographer['name']} for {format_indian_date(event_date)} is Pending confirmation.",
    )

    flash("Booking request submitted! You can track updates in your dashboard.", "success")
    return redirect(url_for("customer_dashboard"))


@app.route("/photographer/<photographer_id>/review", methods=["POST"])
@login_required(roles=["customer"])
def submit_review(photographer_id):
    customer = get_current_user()
    booking_id = request.form.get("booking_id", "").strip()
    rating_raw = request.form.get("rating", "").strip()
    comment = request.form.get("comment", "").strip()

    try:
        rating = int(rating_raw)
        if rating < 1 or rating > 5:
            raise ValueError()
    except ValueError:
        flash("Please choose a star rating between 1 and 5.", "warning")
        return redirect(url_for("photographer_profile", photographer_id=photographer_id))

    if not comment:
        flash("Please write a brief review comment.", "warning")
        return redirect(url_for("photographer_profile", photographer_id=photographer_id))

    booking = DATA_STORE.get_item(TABLE_BOOKINGS, booking_id)
    if (
        not booking
        or booking.get("customer_id") != customer["customer_id"]
        or booking.get("photographer_id") != photographer_id
    ):
        flash("Invalid booking selected for review.", "danger")
        return redirect(url_for("photographer_profile", photographer_id=photographer_id))

    if booking.get("status") != "Completed":
        flash("Only customers with Completed bookings can submit a review.", "danger")
        return redirect(url_for("photographer_profile", photographer_id=photographer_id))

    existing_reviews = DATA_STORE.scan_all(TABLE_REVIEWS)
    if booking.get("reviewed") or any(r.get("booking_id") == booking_id for r in existing_reviews):
        flash("A review has already been submitted for this booking.", "warning")
        return redirect(url_for("photographer_profile", photographer_id=photographer_id))

    review = {
        "review_id": f"rev_{uuid.uuid4().hex[:10]}",
        "booking_id": booking_id,
        "photographer_id": photographer_id,
        "customer_id": customer["customer_id"],
        "customer_name": customer["name"],
        "rating": rating,
        "comment": comment,
        "review_date": date.today().isoformat(),
        "status": "Approved",
        "is_demo": False,
        "created_at": now_iso(),
    }

    DATA_STORE.put_item(TABLE_REVIEWS, review)
    booking["reviewed"] = True
    booking["updated_at"] = now_iso()
    DATA_STORE.put_item(TABLE_BOOKINGS, booking)
    recalculate_photographer_rating(photographer_id)

    logger.info(
        "Review submitted: %s by customer=%s for photographer=%s (%s stars)",
        review["review_id"], customer["customer_id"], photographer_id, rating,
    )
    flash("Thank you! Your review has been published.", "success")
    return redirect(url_for("photographer_profile", photographer_id=photographer_id))


@app.route("/contact", methods=["GET", "POST"])
def contact():
    if request.method == "POST":
        name = request.form.get("name", "").strip()
        email = request.form.get("email", "").strip()
        role = request.form.get("role", "Customer").strip()
        subject = request.form.get("subject", "").strip()
        message = request.form.get("message", "").strip()

        if not name or not validate_email(email) or not subject or not message:
            flash("Please complete all fields with a valid email address.", "warning")
            return render_template("contact.html")

        enquiry = {
            "enquiry_id": f"enq_{uuid.uuid4().hex[:10]}",
            "name": name,
            "email": email,
            "role": role if role in ("Customer", "Photographer", "Visitor") else "Visitor",
            "subject": subject,
            "message": message,
            "status": "New",
            "is_demo": False,
            "created_at": now_iso(),
        }
        DATA_STORE.put_item(TABLE_ENQUIRIES, enquiry)
        logger.info("Contact enquiry stored: %s from %s (%s)", enquiry["enquiry_id"], email, role)
        DATA_STORE.add_notification(
            "admin_001",
            "New Contact Enquiry",
            f"From {name} ({role}, {email}): {subject}",
        )
        flash("Your enquiry has been received. Our team will get back to you soon.", "success")
        return redirect(url_for("contact"))

    return render_template("contact.html")


# ---------------------------------------------------------------------------
# Authentication Routes: Register (Email / Mobile), Login (Email / Mobile),
# Forgot Password (Registered Email OTP across Customer/Photographer/Admin)
# ---------------------------------------------------------------------------

@app.route("/register", methods=["GET", "POST"])
def register():
    if request.method == "POST":
        role = request.form.get("role", "customer").strip().lower()
        signup_mode = request.form.get("signup_mode", "email_mobile").strip().lower()
        name = request.form.get("name", "").strip()
        email = request.form.get("email", "").strip().lower()
        mobile_raw = request.form.get("mobile", "").strip()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        if role not in ("customer", "photographer"):
            flash("Invalid registration role selected.", "danger")
            return render_template("register.html", selected_role=role, signup_mode=signup_mode)

        if role == "photographer":
            signup_mode = "email_mobile"

        if not name or len(name) < 2:
            flash("Please enter your full name.", "warning")
            return render_template("register.html", selected_role=role, signup_mode=signup_mode)

        normalized_mobile = validate_indian_mobile(mobile_raw)
        if not normalized_mobile:
            flash("Please enter a valid Indian mobile number (+91 followed by 10 digits starting with 6–9).", "warning")
            return render_template("register.html", selected_role=role, signup_mode=signup_mode)

        # Email is required for Photographers and Email+Mobile signups; optional for Quick Mobile Customer signup
        if signup_mode == "email_mobile" or email:
            if not validate_email(email):
                flash("Please enter a valid email address.", "warning")
                return render_template("register.html", selected_role=role, signup_mode=signup_mode)

        if len(password) < 6:
            flash("Password must be at least 6 characters long.", "warning")
            return render_template("register.html", selected_role=role, signup_mode=signup_mode)

        if password != confirm_password:
            flash("Password and Confirm Password do not match.", "warning")
            return render_template("register.html", selected_role=role, signup_mode=signup_mode)

        table_name = ROLE_CONFIG[role]["table"]
        role_label = ROLE_CONFIG[role]["label"]

        if email and DATA_STORE.find_by_field(table_name, "email", email):
            flash(f"A {role_label} account with this email already exists. Please log in.", "warning")
            return redirect(url_for("login", role=role))

        if DATA_STORE.find_by_mobile(table_name, normalized_mobile):
            flash(f"A {role_label} account with this mobile number already exists. Please log in.", "warning")
            return redirect(url_for("login", role=role))

        if role == "customer":
            city = request.form.get("city", "Hyderabad").strip()
            customer = {
                "customer_id": f"cust_{uuid.uuid4().hex[:10]}",
                "name": name,
                "email": email,
                "mobile": normalized_mobile,
                "city": city,
                "password_hash": generate_password_hash(password),
                "role": "customer",
                "is_demo": False,
                "created_at": now_iso(),
            }
            DATA_STORE.put_item(TABLE_CUSTOMERS, customer)
            session["user_id"] = customer["customer_id"]
            session["user_role"] = "customer"
            logger.info("New customer registered: %s (mobile=%s, email=%s)",
                        customer["customer_id"], normalized_mobile, email or "none")
            flash(f"Welcome to CaptureMoments, {name}! You can sign in anytime using your mobile number or email.", "success")
            return redirect(url_for("customer_dashboard"))

        # Photographer Registration
        location = request.form.get("location", "Hyderabad").strip()
        gender = request.form.get("gender", "Prefer not to disclose").strip()
        try:
            experience_years = max(0, int(request.form.get("experience_years", 1)))
        except ValueError:
            experience_years = 1
        try:
            price_4hr = max(1000, int(request.form.get("price_4hr", 15000)))
        except ValueError:
            price_4hr = 15000
        try:
            price_9hr = max(1000, int(request.form.get("price_9hr", 30000)))
        except ValueError:
            price_9hr = 30000

        specializations = request.form.getlist("specializations") or ["Wedding"]
        styles = request.form.getlist("styles") or ["Candid"]
        bio = request.form.get("bio", "").strip() or (
            f"Professional photographer based in {location} specializing in {', '.join(specializations)}."
        )

        photographer = {
            "photographer_id": f"phot_{uuid.uuid4().hex[:10]}",
            "name": name,
            "email": email,
            "mobile": normalized_mobile,
            "password_hash": generate_password_hash(password),
            "gender": gender,
            "location": location,
            "experience_years": experience_years,
            "specializations": specializations,
            "styles": styles,
            "bio": bio,
            "price_4hr": price_4hr,
            "price_9hr": price_9hr,
            "portfolio_photos": [],
            "previous_works": [],
            "unavailable_dates": [],
            "avg_rating": 0.0,
            "review_count": 0,
            "role": "photographer",
            "is_active": True,
            "is_demo": False,
            "created_at": now_iso(),
        }
        DATA_STORE.put_item(TABLE_PHOTOGRAPHERS, photographer)
        session["user_id"] = photographer["photographer_id"]
        session["user_role"] = "photographer"
        logger.info("New photographer registered: %s (mobile=%s, email=%s)",
                    photographer["photographer_id"], normalized_mobile, email)
        flash("Photographer profile created! Add portfolio photos and availability below.", "success")
        return redirect(url_for("photographer_dashboard"))

    selected_role = request.args.get("role", "customer")
    signup_mode = request.args.get("mode", "email_mobile")
    return render_template("register.html", selected_role=selected_role, signup_mode=signup_mode)


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        role = request.form.get("role", "customer").strip().lower()
        identifier = (request.form.get("identifier") or request.form.get("email") or "").strip()
        password = request.form.get("password", "")

        cfg = ROLE_CONFIG.get(role)
        if not cfg:
            flash("Invalid login role.", "danger")
            return render_template("login.html", selected_role="customer", identifier=identifier)

        if not identifier:
            flash("Please enter your registered Email Address or Indian Mobile Number.", "warning")
            return render_template("login.html", selected_role=role, identifier=identifier)

        # Look up user by Indian Mobile Number (+91 / 10-digit) OR Email Address
        if extract_indian_mobile_digits(identifier):
            user = DATA_STORE.find_by_mobile(cfg["table"], identifier)
        else:
            user = DATA_STORE.find_by_field(cfg["table"], "email", identifier.lower())

        if not user or not check_password_hash(user.get("password_hash", ""), password):
            flash("Invalid email/mobile number or password for the selected role.", "danger")
            return render_template("login.html", selected_role=role, identifier=identifier)

        if role == "photographer" and not user.get("is_active", True):
            flash("Your photographer account is currently deactivated. Please contact Admin.", "danger")
            return render_template("login.html", selected_role=role, identifier=identifier)

        session["user_id"] = user[cfg["pk"]]
        session["user_role"] = role
        logger.info("User logged in: %s (%s)", user[cfg["pk"]], role)
        flash(f"Signed in as {user['name']}.", "success")

        next_url = request.args.get("next")
        if next_url and next_url.startswith("/"):
            return redirect(next_url)
        return redirect(url_for(cfg["dashboard"]))

    selected_role = request.args.get("role", "customer")
    if selected_role not in ROLE_CONFIG:
        selected_role = "customer"
    return render_template("login.html", selected_role=selected_role, identifier="")


@app.route("/forgot-password", methods=["GET", "POST"])
def forgot_password():
    if request.method == "POST":
        role = request.form.get("role", "customer").strip().lower()
        email = request.form.get("email", "").strip().lower()

        cfg = ROLE_CONFIG.get(role)
        if not cfg:
            flash("Please choose a valid portal role.", "danger")
            return render_template("forgot_password.html", selected_role="customer", email=email)

        if not validate_email(email):
            flash("Please enter a valid registered email address.", "warning")
            return render_template("forgot_password.html", selected_role=role, email=email)

        # Verify email is already registered under the selected role portal
        user = DATA_STORE.find_by_field(cfg["table"], "email", email)
        if not user:
            flash(
                f"No registered {cfg['label']} account was found with '{email}'. Please verify your email or portal selection.",
                "danger",
            )
            return render_template("forgot_password.html", selected_role=role, email=email)

        if role == "photographer" and not user.get("is_active", True):
            flash("This photographer account is currently suspended. Please contact Admin.", "danger")
            return render_template("forgot_password.html", selected_role=role, email=email)

        otp_code = f"{secrets.randbelow(900000) + 100000}"
        _, delivery_mode = send_otp_email(email, user["name"], cfg["label"], otp_code)

        session["pwd_reset"] = {
            "role": role,
            "user_id": user[cfg["pk"]],
            "email": email,
            "masked_email": mask_email(email),
            "otp_hash": generate_password_hash(otp_code),
            "expires_at": int(time.time()) + (OTP_EXPIRY_MINUTES * 60),
            "attempts": 0,
            "delivery_mode": delivery_mode,
            "demo_otp": otp_code if delivery_mode == "demo" else "",
        }

        if delivery_mode == "demo":
            flash(
                f"Registered {cfg['label']} email verified! Live SMTP/SES is not configured in local mode, so your 6-digit demo OTP is shown below.",
                "info",
            )
        else:
            flash(
                f"A 6-digit verification OTP has been sent to {mask_email(email)}. It expires in {OTP_EXPIRY_MINUTES} minutes.",
                "success",
            )

        return redirect(url_for("reset_password"))

    selected_role = request.args.get("role", "customer").strip().lower()
    if selected_role not in ROLE_CONFIG:
        selected_role = "customer"
    return render_template("forgot_password.html", selected_role=selected_role, email="")


@app.route("/forgot-password/resend", methods=["POST"])
def resend_reset_otp():
    reset_data = session.get("pwd_reset")
    if not reset_data:
        flash("Your password reset session expired. Please enter your registered email again.", "warning")
        return redirect(url_for("forgot_password"))

    role = reset_data.get("role")
    cfg = ROLE_CONFIG.get(role)
    user = DATA_STORE.get_item(cfg["table"], reset_data.get("user_id")) if cfg else None
    if not user:
        session.pop("pwd_reset", None)
        flash("Account could not be verified. Please start again.", "danger")
        return redirect(url_for("forgot_password"))

    otp_code = f"{secrets.randbelow(900000) + 100000}"
    _, delivery_mode = send_otp_email(reset_data["email"], user["name"], cfg["label"], otp_code)

    reset_data["otp_hash"] = generate_password_hash(otp_code)
    reset_data["expires_at"] = int(time.time()) + (OTP_EXPIRY_MINUTES * 60)
    reset_data["attempts"] = 0
    reset_data["delivery_mode"] = delivery_mode
    reset_data["demo_otp"] = otp_code if delivery_mode == "demo" else ""
    session["pwd_reset"] = reset_data

    if delivery_mode == "demo":
        flash("A fresh 6-digit demo OTP has been generated below.", "info")
    else:
        flash(f"A new 6-digit OTP has been sent to {reset_data['masked_email']}.", "success")
    return redirect(url_for("reset_password"))


@app.route("/reset-password", methods=["GET", "POST"])
def reset_password():
    reset_data = session.get("pwd_reset")
    if not reset_data:
        flash("Please verify your registered email address first to receive an OTP.", "warning")
        return redirect(url_for("forgot_password"))

    if time.time() > reset_data.get("expires_at", 0):
        role = reset_data.get("role", "customer")
        session.pop("pwd_reset", None)
        flash("Your OTP has expired. Please request a new one.", "warning")
        return redirect(url_for("forgot_password", role=role))

    cfg = ROLE_CONFIG.get(reset_data.get("role"))
    if not cfg:
        session.pop("pwd_reset", None)
        return redirect(url_for("forgot_password"))

    if request.method == "POST":
        otp_entered = request.form.get("otp", "").strip()
        new_password = request.form.get("new_password", "")
        confirm_password = request.form.get("confirm_password", "")

        if not re.fullmatch(r"\d{6}", otp_entered):
            flash("Please enter the 6-digit numeric OTP.", "warning")
            return render_template("reset_password.html", reset_data=reset_data, role_label=cfg["label"])

        if not check_password_hash(reset_data.get("otp_hash", ""), otp_entered):
            attempts = int(reset_data.get("attempts", 0)) + 1
            if attempts >= OTP_MAX_ATTEMPTS:
                role = reset_data.get("role", "customer")
                session.pop("pwd_reset", None)
                flash("Too many incorrect OTP attempts. Please request a new OTP.", "danger")
                return redirect(url_for("forgot_password", role=role))
            reset_data["attempts"] = attempts
            session["pwd_reset"] = reset_data
            remaining = OTP_MAX_ATTEMPTS - attempts
            flash(f"Incorrect OTP. You have {remaining} attempt(s) remaining.", "danger")
            return render_template("reset_password.html", reset_data=reset_data, role_label=cfg["label"])

        if len(new_password) < 6:
            flash("New password must be at least 6 characters long.", "warning")
            return render_template("reset_password.html", reset_data=reset_data, role_label=cfg["label"])

        if new_password != confirm_password:
            flash("New Password and Confirm Password do not match.", "warning")
            return render_template("reset_password.html", reset_data=reset_data, role_label=cfg["label"])

        user = DATA_STORE.get_item(cfg["table"], reset_data["user_id"])
        if not user:
            session.pop("pwd_reset", None)
            flash("Account not found.", "danger")
            return redirect(url_for("forgot_password"))

        user["password_hash"] = generate_password_hash(new_password)
        DATA_STORE.put_item(cfg["table"], user)
        role = reset_data["role"]
        session.pop("pwd_reset", None)

        logger.info("Password reset completed via email OTP for %s (%s)", user[cfg["pk"]], role)
        flash("Your password has been reset successfully! Please sign in with your new password.", "success")
        return redirect(url_for("login", role=role))

    return render_template("reset_password.html", reset_data=reset_data, role_label=cfg["label"])


@app.route("/logout")
def logout():
    session.clear()
    flash("You have been signed out.", "info")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Customer Dashboard Routes
# ---------------------------------------------------------------------------

@app.route("/customer/dashboard")
@login_required(roles=["customer"])
def customer_dashboard():
    customer = get_current_user()
    cid = customer["customer_id"]

    all_bookings = [
        b for b in DATA_STORE.scan_all(TABLE_BOOKINGS)
        if b.get("customer_id") == cid
    ]
    all_bookings.sort(key=lambda b: (b.get("event_date", ""), b.get("created_at", "")), reverse=True)

    upcoming_bookings = [
        b for b in all_bookings
        if b.get("status") in ("Pending", "Confirmed")
    ]
    history_bookings = [
        b for b in all_bookings
        if b.get("status") in ("Completed", "Cancelled", "Rejected")
    ]
    notifications = DATA_STORE.get_notifications(cid)

    return render_template(
        "customer_dashboard.html",
        customer=customer,
        upcoming_bookings=upcoming_bookings,
        history_bookings=history_bookings,
        all_bookings=all_bookings,
        notifications=notifications,
    )


@app.route("/customer/booking/<booking_id>/cancel", methods=["POST"])
@login_required(roles=["customer"])
def customer_cancel_booking(booking_id):
    customer = get_current_user()
    booking = DATA_STORE.get_item(TABLE_BOOKINGS, booking_id)
    if not booking or booking.get("customer_id") != customer["customer_id"]:
        flash("Booking not found.", "danger")
        return redirect(url_for("customer_dashboard"))

    if booking.get("status") not in ("Pending", "Confirmed"):
        flash("Only Pending or Confirmed bookings can be cancelled.", "warning")
        return redirect(url_for("customer_dashboard"))

    booking["status"] = "Cancelled"
    booking["updated_at"] = now_iso()
    DATA_STORE.put_item(TABLE_BOOKINGS, booking)

    DATA_STORE.add_notification(
        booking["photographer_id"],
        "Booking Cancelled by Customer",
        f"{customer['name']} cancelled the {booking['event_category']} booking on {format_indian_date(booking['event_date'])}. Slot capacity has been freed.",
    )
    logger.info("Booking %s cancelled by customer %s", booking_id, customer["customer_id"])
    flash("Booking cancelled. Capacity for that date has been released.", "info")
    return redirect(url_for("customer_dashboard"))


# ---------------------------------------------------------------------------
# Photographer Dashboard Routes
# ---------------------------------------------------------------------------

@app.route("/photographer/dashboard")
@login_required(roles=["photographer"])
def photographer_dashboard():
    photographer = get_current_user()
    pid = photographer["photographer_id"]

    bookings = [
        b for b in DATA_STORE.scan_all(TABLE_BOOKINGS)
        if b.get("photographer_id") == pid
    ]
    bookings.sort(key=lambda b: (b.get("event_date", ""), b.get("created_at", "")), reverse=True)

    pending_requests = [b for b in bookings if b.get("status") == "Pending"]
    upcoming_shoots = [b for b in bookings if b.get("status") == "Confirmed"]
    past_bookings = [b for b in bookings if b.get("status") in ("Completed", "Rejected", "Cancelled")]

    reviews = get_approved_reviews_for(pid)
    availability_map = get_date_availability_map(pid, photographer.get("unavailable_dates", []))
    notifications = DATA_STORE.get_notifications(pid)

    return render_template(
        "photographer_dashboard.html",
        photographer=photographer,
        pending_requests=pending_requests,
        upcoming_shoots=upcoming_shoots,
        past_bookings=past_bookings,
        reviews=reviews,
        availability_map=availability_map,
        notifications=notifications,
    )


@app.route("/photographer/profile/update", methods=["POST"])
@login_required(roles=["photographer"])
def photographer_update_profile():
    photographer = get_current_user()

    email = request.form.get("email", "").strip().lower()
    mobile_raw = request.form.get("mobile", "").strip()
    location = request.form.get("location", photographer.get("location", "Hyderabad")).strip()
    gender = request.form.get("gender", "Prefer not to disclose").strip()
    bio = request.form.get("bio", "").strip()

    if not validate_email(email):
        flash("Please provide a valid public contact email.", "warning")
        return redirect(url_for("photographer_dashboard"))

    normalized_mobile = validate_indian_mobile(mobile_raw)
    if not normalized_mobile:
        flash("Please provide a valid Indian mobile number (+91).", "warning")
        return redirect(url_for("photographer_dashboard"))

    existing_email = DATA_STORE.find_by_field(TABLE_PHOTOGRAPHERS, "email", email)
    if existing_email and existing_email["photographer_id"] != photographer["photographer_id"]:
        flash("Another photographer account is already using that email.", "warning")
        return redirect(url_for("photographer_dashboard"))

    existing_mobile = DATA_STORE.find_by_mobile(TABLE_PHOTOGRAPHERS, normalized_mobile)
    if existing_mobile and existing_mobile["photographer_id"] != photographer["photographer_id"]:
        flash("Another photographer account is already using that mobile number.", "warning")
        return redirect(url_for("photographer_dashboard"))

    try:
        experience_years = max(0, int(request.form.get("experience_years", 1)))
        price_4hr = max(1000, int(request.form.get("price_4hr", 15000)))
        price_9hr = max(1000, int(request.form.get("price_9hr", 30000)))
    except ValueError:
        flash("Experience and INR pricing must be valid numbers.", "warning")
        return redirect(url_for("photographer_dashboard"))

    specializations = request.form.getlist("specializations") or photographer.get("specializations", ["Wedding"])
    styles = request.form.getlist("styles") or photographer.get("styles", ["Candid"])

    photographer["email"] = email
    photographer["mobile"] = normalized_mobile
    photographer["location"] = location
    photographer["gender"] = gender
    photographer["experience_years"] = experience_years
    photographer["price_4hr"] = price_4hr
    photographer["price_9hr"] = price_9hr
    photographer["specializations"] = specializations
    photographer["styles"] = styles
    photographer["bio"] = bio

    DATA_STORE.put_item(TABLE_PHOTOGRAPHERS, photographer)
    logger.info("Photographer profile updated: %s", photographer["photographer_id"])
    flash("Profile & INR pricing packages updated.", "success")
    return redirect(url_for("photographer_dashboard"))


@app.route("/photographer/portfolio/add", methods=["POST"])
@login_required(roles=["photographer"])
def photographer_add_portfolio():
    photographer = get_current_user()
    title = request.form.get("title", "").strip() or "Portfolio Capture"
    category = request.form.get("category", "Wedding").strip()
    image_url = request.form.get("image_url", "").strip()

    if not image_url:
        flash("Please provide an image URL or upload an image file.", "warning")
        return redirect(url_for("photographer_dashboard"))

    photos = list(photographer.get("portfolio_photos") or [])
    photos.insert(
        0,
        {
            "id": f"pf_{uuid.uuid4().hex[:8]}",
            "title": title,
            "category": category,
            "url": image_url,
        },
    )
    photographer["portfolio_photos"] = photos
    DATA_STORE.put_item(TABLE_PHOTOGRAPHERS, photographer)
    flash("Portfolio photograph added.", "success")
    return redirect(url_for("photographer_dashboard"))


@app.route("/photographer/portfolio/delete/<photo_id>", methods=["POST"])
@login_required(roles=["photographer"])
def photographer_delete_portfolio(photo_id):
    photographer = get_current_user()
    photographer["portfolio_photos"] = [
        p for p in (photographer.get("portfolio_photos") or []) if p.get("id") != photo_id
    ]
    DATA_STORE.put_item(TABLE_PHOTOGRAPHERS, photographer)
    flash("Portfolio photograph removed.", "info")
    return redirect(url_for("photographer_dashboard"))


@app.route("/photographer/works/add", methods=["POST"])
@login_required(roles=["photographer"])
def photographer_add_work():
    photographer = get_current_user()
    title = request.form.get("title", "").strip()
    location = request.form.get("location", "").strip()
    event_date = request.form.get("event_date", "").strip()
    description = request.form.get("description", "").strip()
    image_url = request.form.get("image_url", "").strip()

    if not title or not location or not event_date:
        flash("Please fill in title, location, and event date for the previous work.", "warning")
        return redirect(url_for("photographer_dashboard"))

    works = list(photographer.get("previous_works") or [])
    works.insert(
        0,
        {
            "id": f"pw_{uuid.uuid4().hex[:8]}",
            "title": title,
            "location": location,
            "event_date": event_date,
            "description": description,
            "image_url": image_url
            or "https://images.unsplash.com/photo-1519741497674-611481863552?auto=format&fit=crop&w=800&q=80",
        },
    )
    photographer["previous_works"] = works
    DATA_STORE.put_item(TABLE_PHOTOGRAPHERS, photographer)
    flash("Previous work added to your showcase.", "success")
    return redirect(url_for("photographer_dashboard"))


@app.route("/photographer/works/delete/<work_id>", methods=["POST"])
@login_required(roles=["photographer"])
def photographer_delete_work(work_id):
    photographer = get_current_user()
    photographer["previous_works"] = [
        w for w in (photographer.get("previous_works") or []) if w.get("id") != work_id
    ]
    DATA_STORE.put_item(TABLE_PHOTOGRAPHERS, photographer)
    flash("Previous work removed.", "info")
    return redirect(url_for("photographer_dashboard"))


@app.route("/photographer/availability/toggle", methods=["POST"])
@login_required(roles=["photographer"])
def photographer_toggle_availability():
    photographer = get_current_user()
    target_date = request.form.get("target_date", "").strip()
    action = request.form.get("action", "block").strip()

    if not target_date:
        flash("Please select a date.", "warning")
        return redirect(url_for("photographer_dashboard"))

    unavailable = list(photographer.get("unavailable_dates") or [])
    if action == "block" and target_date not in unavailable:
        unavailable.append(target_date)
        flash(f"Marked {format_indian_date(target_date)} as unavailable.", "info")
    elif action == "unblock" and target_date in unavailable:
        unavailable.remove(target_date)
        flash(f"Opened {format_indian_date(target_date)} for bookings.", "success")

    unavailable.sort()
    photographer["unavailable_dates"] = unavailable
    DATA_STORE.put_item(TABLE_PHOTOGRAPHERS, photographer)
    return redirect(url_for("photographer_dashboard"))


@app.route("/photographer/booking/<booking_id>/<action>", methods=["POST"])
@login_required(roles=["photographer"])
def photographer_booking_action(booking_id, action):
    photographer = get_current_user()
    pid = photographer["photographer_id"]
    booking = DATA_STORE.get_item(TABLE_BOOKINGS, booking_id)

    if not booking or booking.get("photographer_id") != pid:
        flash("Booking not found.", "danger")
        return redirect(url_for("photographer_dashboard"))

    if action == "accept":
        if booking.get("status") != "Pending":
            flash("Only Pending bookings can be accepted.", "warning")
            return redirect(url_for("photographer_dashboard"))

        confirmed_count = get_confirmed_shoots_count(pid, booking["event_date"])
        if confirmed_count >= MAX_CONFIRMED_SHOOTS_PER_DAY:
            flash(
                f"Cannot confirm: {format_indian_date(booking['event_date'])} already has {MAX_CONFIRMED_SHOOTS_PER_DAY} confirmed shoots.",
                "danger",
            )
            return redirect(url_for("photographer_dashboard"))

        booking["status"] = "Confirmed"
        booking["updated_at"] = now_iso()
        DATA_STORE.put_item(TABLE_BOOKINGS, booking)
        DATA_STORE.add_notification(
            booking["customer_id"],
            "Booking Confirmed",
            f"Great news! {photographer['name']} confirmed your {booking['event_category']} shoot on {format_indian_date(booking['event_date'])}.",
        )
        flash("Booking confirmed! Customer has been notified.", "success")

    elif action == "reject":
        if booking.get("status") not in ("Pending", "Confirmed"):
            flash("Booking cannot be rejected from its current state.", "warning")
            return redirect(url_for("photographer_dashboard"))
        booking["status"] = "Rejected"
        booking["updated_at"] = now_iso()
        DATA_STORE.put_item(TABLE_BOOKINGS, booking)
        DATA_STORE.add_notification(
            booking["customer_id"],
            "Booking Request Declined",
            f"{photographer['name']} is unable to accept your request for {format_indian_date(booking['event_date'])}. Please explore other available photographers.",
        )
        flash("Booking request rejected (does not consume daily capacity).", "info")

    elif action == "complete":
        if booking.get("status") != "Confirmed":
            flash("Only Confirmed bookings can be marked as Completed.", "warning")
            return redirect(url_for("photographer_dashboard"))
        booking["status"] = "Completed"
        booking["updated_at"] = now_iso()
        DATA_STORE.put_item(TABLE_BOOKINGS, booking)
        DATA_STORE.add_notification(
            booking["customer_id"],
            "Shoot Completed - Leave a Review",
            f"Your {booking['event_category']} shoot with {photographer['name']} is marked Completed. You can now rate and review your experience!",
        )
        flash("Shoot marked as Completed. Customer can now submit a review.", "success")

    else:
        flash("Invalid booking action.", "danger")

    logger.info("Photographer %s performed '%s' on booking %s", pid, action, booking_id)
    return redirect(url_for("photographer_dashboard"))


# ---------------------------------------------------------------------------
# Admin Dashboard Routes
# ---------------------------------------------------------------------------

@app.route("/admin/dashboard")
@login_required(roles=["admin"])
def admin_dashboard():
    customers = DATA_STORE.scan_all(TABLE_CUSTOMERS)
    photographers = DATA_STORE.scan_all(TABLE_PHOTOGRAPHERS)
    bookings = DATA_STORE.scan_all(TABLE_BOOKINGS)
    reviews = DATA_STORE.scan_all(TABLE_REVIEWS)
    enquiries = DATA_STORE.scan_all(TABLE_ENQUIRIES)

    bookings.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    reviews.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    enquiries.sort(key=lambda x: x.get("created_at", ""), reverse=True)

    photographer_names = {p["photographer_id"]: p["name"] for p in photographers}
    for r in reviews:
        r["photographer_name"] = photographer_names.get(r.get("photographer_id"), r.get("photographer_id"))

    stats = {
        "customers": len(customers),
        "photographers": len(photographers),
        "bookings": len(bookings),
        "confirmed_bookings": sum(1 for b in bookings if b.get("status") == "Confirmed"),
        "reviews": len(reviews),
        "enquiries": len(enquiries),
        "open_enquiries": sum(1 for e in enquiries if e.get("status") != "Resolved"),
    }

    aws_status = {
        "dynamodb": DATA_STORE.backend_label,
        "sns": DATA_STORE.sns_status,
        "cloudwatch": f"Active ({CLOUDWATCH_LOG_GROUP})" if any(
            isinstance(h, CloudWatchLogsHandler) and h.enabled for h in logger.handlers
        ) else "Local Console Fallback (Active on EC2 with IAM Role)",
        "region": AWS_REGION,
    }

    return render_template(
        "admin_dashboard.html",
        customers=customers,
        photographers=photographers,
        bookings=bookings,
        reviews=reviews,
        enquiries=enquiries,
        stats=stats,
        aws_status=aws_status,
    )


@app.route("/admin/photographer/<photographer_id>/toggle", methods=["POST"])
@login_required(roles=["admin"])
def admin_toggle_photographer(photographer_id):
    p = DATA_STORE.get_item(TABLE_PHOTOGRAPHERS, photographer_id)
    if p:
        p["is_active"] = not p.get("is_active", True)
        DATA_STORE.put_item(TABLE_PHOTOGRAPHERS, p)
        flash(
            f"{p['name']} is now {'Active' if p['is_active'] else 'Suspended'}.",
            "info",
        )
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/customer/<customer_id>/delete", methods=["POST"])
@login_required(roles=["admin"])
def admin_delete_customer(customer_id):
    DATA_STORE.delete_item(TABLE_CUSTOMERS, customer_id)
    flash("Customer account removed.", "info")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/photographer/<photographer_id>/delete", methods=["POST"])
@login_required(roles=["admin"])
def admin_delete_photographer(photographer_id):
    DATA_STORE.delete_item(TABLE_PHOTOGRAPHERS, photographer_id)
    flash("Photographer profile removed.", "info")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/booking/<booking_id>/status", methods=["POST"])
@login_required(roles=["admin"])
def admin_update_booking(booking_id):
    new_status = request.form.get("status", "").strip()
    booking = DATA_STORE.get_item(TABLE_BOOKINGS, booking_id)
    if not booking or new_status not in ("Pending", "Confirmed", "Completed", "Rejected", "Cancelled"):
        flash("Invalid booking update.", "danger")
        return redirect(url_for("admin_dashboard"))

    if new_status == "Confirmed" and booking.get("status") != "Confirmed":
        cnt = get_confirmed_shoots_count(booking["photographer_id"], booking["event_date"])
        if cnt >= MAX_CONFIRMED_SHOOTS_PER_DAY:
            flash(
                f"Cannot confirm booking: daily limit ({MAX_CONFIRMED_SHOOTS_PER_DAY}) reached for {format_indian_date(booking['event_date'])}.",
                "danger",
            )
            return redirect(url_for("admin_dashboard"))

    booking["status"] = new_status
    booking["updated_at"] = now_iso()
    DATA_STORE.put_item(TABLE_BOOKINGS, booking)
    flash(f"Booking {booking_id} updated to {new_status}.", "success")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/review/<review_id>/<action>", methods=["POST"])
@login_required(roles=["admin"])
def admin_moderate_review(review_id, action):
    review = DATA_STORE.get_item(TABLE_REVIEWS, review_id)
    if not review:
        flash("Review not found.", "warning")
        return redirect(url_for("admin_dashboard"))

    pid = review.get("photographer_id")
    if action == "approve":
        review["status"] = "Approved"
        DATA_STORE.put_item(TABLE_REVIEWS, review)
        flash("Review approved.", "success")
    elif action == "hide":
        review["status"] = "Hidden"
        DATA_STORE.put_item(TABLE_REVIEWS, review)
        flash("Review hidden from public profile.", "info")
    elif action == "delete":
        DATA_STORE.delete_item(TABLE_REVIEWS, review_id)
        flash("Review deleted.", "info")

    if pid:
        recalculate_photographer_rating(pid)
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/enquiry/<enquiry_id>/status", methods=["POST"])
@login_required(roles=["admin"])
def admin_update_enquiry(enquiry_id):
    enquiry = DATA_STORE.get_item(TABLE_ENQUIRIES, enquiry_id)
    new_status = request.form.get("status", "Resolved").strip()
    if enquiry and new_status in ("New", "In Progress", "Resolved"):
        enquiry["status"] = new_status
        DATA_STORE.put_item(TABLE_ENQUIRIES, enquiry)
        flash(f"Enquiry marked as {new_status}.", "success")
    return redirect(url_for("admin_dashboard"))


# ---------------------------------------------------------------------------
# Health Check Endpoint (Useful for EC2 / Load Balancer / Verification)
# ---------------------------------------------------------------------------

@app.route("/health")
def health():
    return {
        "status": "ok",
        "app": "CaptureMoments",
        "storage": DATA_STORE.backend_label,
        "region": AWS_REGION,
    }


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    debug_mode = os.environ.get("FLASK_DEBUG", "true").lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
