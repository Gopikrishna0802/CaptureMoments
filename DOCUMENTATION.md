# CaptureMoments — Project Documentation

> **Tagline:** *"Every picture tells a story. Let us help you capture yours."*

CaptureMoments is a responsive, AWS-backed photographer discovery and booking web platform tailored specifically for Indian users. It enables customers to search, filter, compare, review, and book professional photographers across Indian cities for weddings, pre-wedding shoots, engagements, birthdays, events, portraits, fashion, and product photography.

---

## 1. Architecture Overview

```mermaid
flowchart LR
    U["Customers, Photographers & Admin (Browser)"] -->|HTTPS / HTTP| EC2["Amazon EC2 (Python Flask + Gunicorn)"]
    EC2 -->|IAM Role (Boto3, No Hardcoded Keys)| DDB["Amazon DynamoDB (6 Tables)"]
    EC2 -->|IAM Role (Boto3)| SNS["Amazon SNS (Booking & Status Alerts)"]
    EC2 -->|IAM Role (Boto3)| CW["Amazon CloudWatch Logs (/capturemoments/application)"]
```

---

## 2. Folder Structure

The project adheres strictly to a clean, beginner-friendly layout with **no separate `static/` folder** (all CSS and JavaScript live inside the HTML templates):

```text
photography/
├── app.py                     # Complete Python Flask backend + Boto3 AWS integration
├── requirements.txt           # Python dependencies (Flask, boto3, Werkzeug, gunicorn)
├── DOCUMENTATION.md           # Full project, DynamoDB, and AWS setup guide
└── templates/
    ├── base.html              # Master layout, nude palette CSS, typography, 1s password eye JS
    ├── index.html             # Homepage, hero, quotes, search filters, top studios, portfolio
    ├── compare.html           # Side-by-side photographer & INR package comparison
    ├── photographer_profile.html # Individual studio page, gallery, 3/day availability, booking, reviews
    ├── login.html             # Role-based login (Email or +91 Mobile), 1s eye reveal, Forgot Password
    ├── register.html          # Customer & Photographer registration (Email+Mobile or Mobile Quick Sign-Up)
    ├── forgot_password.html   # Registered email verification & OTP request for all 3 portals
    ├── reset_password.html    # 6-digit OTP verification & new password setup with 1s eye reveal
    ├── customer_dashboard.html     # Upcoming bookings, history, cancel, leave review
    ├── photographer_dashboard.html # Profile/INR pricing, availability, portfolio, works, requests
    ├── admin_dashboard.html        # Manage users, bookings, review moderation, enquiries, AWS status
    └── contact.html           # Admin contact desk (+91 8309218534, email) & enquiry form
```

---

## 3. Visual Design & Indian Localization

### Nude & Neutral Studio Colour Palette
| Role | Colour Name | Hex Code |
| :--- | :--- | :--- |
| Primary Background | Ivory | `#F8F3ED` |
| Secondary Surface | Beige | `#E8DCCF` |
| Soft Accent | Nude Peach | `#E8CFC2` |
| Highlight / Pill | Champagne | `#D8C3A5` |
| Muted Text / Borders | Taupe | `#A58D7A` |
| Primary Ink / Buttons | Dark Brown | `#3B302A` |

### Typography
- **Headings & Highlighted Text:** `Playfair Display` (Italic)
- **General Website Copy:** `Poppins` (Italic)
- **Customer & Photographer Names:** `Times New Roman` (Normal style)

### Indian Localization Rules
- **Currency:** Indian Rupees (`₹`) formatted in the Indian numbering system (e.g., `₹28,000`, `₹1,25,000`).
- **Mobile Numbers:** Validated `+91` 10-digit Indian mobile numbers starting with `6`–`9`.
- **Date Format:** Displayed in Indian `DD-MM-YYYY` format (`in_date` filter).
- **Sample Cities:** Hyderabad, Bengaluru, Chennai, Mumbai, Vijayawada, Tirupati, Visakhapatnam, Pune, Delhi NCR, Kochi.

---

## 4. Core Business Rules & Security Features

1. **Three User Roles:**
   - **Customers:** Register/login, search with 8 requirement filters, compare up to 3 photographers, submit booking requests (4-hour or 9-hour packages), cancel bookings, track status, and submit reviews for completed shoots.
   - **Photographers:** Register/login, edit public email/location/optional gender symbol (`♂` / `♀`), manage 4-hour and 9-hour INR pricing, upload portfolio photos (URL or auto-compressed file), add previous works, block/unblock dates, and Accept/Reject/Complete bookings.
   - **Admin:** Manage customers, activate/suspend/delete photographers, update booking statuses, moderate reviews (`Approve` / `Hide` / `Delete` with automatic rating recalculation), review contact enquiries, and inspect AWS integration status.
2. **Daily Booking Capacity Limit (Max 3 Confirmed Shoots/Day):**
   - Each photographer can have at most **3 confirmed shoots per date**.
   - Validated in `app.py` both when a Customer submits a booking request AND when a Photographer or Admin confirms (`Accept`) a request.
   - `Cancelled` and `Rejected` bookings do not consume daily capacity.
3. **Reviews & Ratings Integrity:**
   - Rating scale: `1` to `5` stars with written comment, customer name, and date.
   - Only customers with a **`Completed`** booking for that photographer can submit a review, limited to **one review per booking**.
   - Average rating (`avg_rating`) and review count recalculate automatically whenever reviews are added or moderated.
   - Demonstration profiles and sample reviews are clearly badged (`Demo Profile` / `Demonstration Review`).
4. **Password Security, Mobile Auth & Email OTP Reset:**
   - Passwords are hashed using `werkzeug.security.generate_password_hash`.
   - Every password and confirm-password input on Login, Registration, and Password Reset includes an eye icon button (`data-password-toggle`) that reveals the text for **1,000 ms (~1 second)** and automatically hides it again.
   - **Login & Registration by Mobile Number:** Customers, Photographers, and Admin can log in using either their Email ID or their `+91` / 10-digit Indian mobile number; Customers can also choose **Mobile Number (+91) Quick Sign-Up** on registration, and duplicate checks enforce unique Email and Mobile Numbers.
   - **Forgot Password via Registered Email OTP (All 3 Portals):** `/forgot-password` checks that the entered Email ID is already registered under the chosen portal (`Customer`, `Photographer`, or `Admin`) before generating a 6-digit OTP (10-minute expiry, max 5 attempts). Supports live delivery via SMTP (`SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASSWORD`, `SMTP_FROM`) or Amazon SES (`SES_SENDER_EMAIL`), with a built-in demo OTP preview when no mail server is configured locally.
5. **Contact Us Desk:**
   - Configurable in `app.py` (`ADMIN_CONTACT_CONFIG` / env vars `ADMIN_CONTACT_MOBILE`, `ADMIN_CONTACT_EMAIL`).
   - Default Administrator Details: `+91 8309218534` (click-to-call `tel:`) and `srirampotnuru24@gmail.com` (click-to-email `mailto:`).

---

## 5. Amazon DynamoDB Database Design

CaptureMoments uses **6 dedicated DynamoDB tables** in region `ap-south-1` (Mumbai) by default:

| # | Table Name | Partition Key (Type) | Purpose & Key Attributes |
| :-: | :--- | :--- | :--- |
| 1 | `CaptureMoments_Customers` | `customer_id` (`String`) | Customer accounts (`name`, `email`, `mobile`, `city`, `password_hash`, `role`, `is_demo`, `created_at`) |
| 2 | `CaptureMoments_Photographers` | `photographer_id` (`String`) | Studio profiles (`name`, `email`, `mobile`, `password_hash`, `gender`, `location`, `experience_years`, `specializations`, `styles`, `bio`, `price_4hr`, `price_9hr`, `portfolio_photos`, `previous_works`, `unavailable_dates`, `avg_rating`, `review_count`, `is_active`, `is_demo`) |
| 3 | `CaptureMoments_Bookings` | `booking_id` (`String`) | Shoot bookings (`customer_id`, `photographer_id`, `event_category`, `photography_style`, `event_location`, `event_date`, `duration_hours`, `package_price`, `notes`, `status`, `reviewed`, `created_at`, `updated_at`) |
| 4 | `CaptureMoments_Reviews` | `review_id` (`String`) | Verified reviews (`booking_id`, `photographer_id`, `customer_id`, `customer_name`, `rating`, `comment`, `review_date`, `status`, `is_demo`) |
| 5 | `CaptureMoments_ContactEnquiries` | `enquiry_id` (`String`) | Contact Us form submissions (`name`, `email`, `role`, `subject`, `message`, `status`, `created_at`) |
| 6 | `CaptureMoments_Admins` | `admin_id` (`String`) | Admin accounts (`name`, `email`, `mobile`, `password_hash`, `role`, `created_at`) |

### Manual Instructions to Create Tables in AWS Console

Repeat the steps below for each of the 6 tables in **AWS Management Console** (recommended region: **Asia Pacific (Mumbai) `ap-south-1`**):

1. Sign in to the **AWS Management Console** and open **DynamoDB**.
2. Click **Create table**.
3. Enter the exact **Table name** and **Partition key** (`String`) from the table below:
   - Table 1: Name = `CaptureMoments_Customers`, Partition key = `customer_id` (`String`)
   - Table 2: Name = `CaptureMoments_Photographers`, Partition key = `photographer_id` (`String`)
   - Table 3: Name = `CaptureMoments_Bookings`, Partition key = `booking_id` (`String`)
   - Table 4: Name = `CaptureMoments_Reviews`, Partition key = `review_id` (`String`)
   - Table 5: Name = `CaptureMoments_ContactEnquiries`, Partition key = `enquiry_id` (`String`)
   - Table 6: Name = `CaptureMoments_Admins`, Partition key = `admin_id` (`String`)
4. Leave **Sort key** empty.
5. Under **Table settings**, select **Customize settings** -> **On-demand** capacity mode (ideal for low-cost/free-tier college demos) or **Provisioned** (`1` RCU / `1` WCU).
6. Click **Create table** and wait until status becomes **Active**.

*(Note: `app.py` connects to these tables via `boto3.resource("dynamodb", region_name=AWS_REGION)` and automatically seeds clearly labelled demonstration data if the tables are empty on first launch.)*

---

## 6. AWS IAM, SNS, CloudWatch & EC2 Deployment Guide

### Step A: Create an IAM Role for EC2 (No Hardcoded Credentials)
1. Open **AWS IAM Console** -> **Roles** -> **Create role**.
2. Choose **AWS service** -> **EC2** -> **Next**.
3. Attach policies (or a least-privilege custom policy):
   - `AmazonDynamoDBFullAccess` (or scoped to `CaptureMoments_*` tables)
   - `AmazonSNSFullAccess` (or `sns:Publish` on your topic ARN)
   - `CloudWatchLogsFullAccess` (for `/capturemoments/application` log group)
4. Name the role `CaptureMoments-EC2-Role` and click **Create role**.

### Step B: Create an Amazon SNS Topic
1. Open **Amazon SNS Console** -> **Topics** -> **Create topic**.
2. Select **Standard**, name it `CaptureMoments-Notifications`, and click **Create topic**.
3. Copy the **Topic ARN** (e.g., `arn:aws:sns:ap-south-1:123456789012:CaptureMoments-Notifications`).
4. Under **Subscriptions**, click **Create subscription**, select **Email**, enter your demo notification email, and confirm the subscription email sent to your inbox.

### Step C: Launch & Configure Amazon EC2
1. Launch an **EC2 Instance** (Amazon Linux 2023 or Ubuntu 22.04 LTS, `t2.micro` or `t3.micro`).
2. Under **Advanced details** -> **IAM instance profile**, select `CaptureMoments-EC2-Role`.
3. Configure the **Security Group** inbound rules:
   - `SSH (22)` from your IP
   - `Custom TCP (5000)` (or `HTTP 80`) from `0.0.0.0/0`
4. SSH into your EC2 instance and set up the app:
   ```bash
   sudo apt update && sudo apt install -y python3 python3-pip python3-venv
   cd /home/ubuntu/photography
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```
5. Export environment variables and start the app with Gunicorn:
   ```bash
   export AWS_REGION="ap-south-1"
   export STORAGE_MODE="aws"
   export SNS_TOPIC_ARN="arn:aws:sns:ap-south-1:YOUR_ACCOUNT_ID:CaptureMoments-Notifications"
   export FLASK_SECRET_KEY="replace-with-strong-random-key"
   export FLASK_DEBUG="false"
   gunicorn -w 2 -b 0.0.0.0:5000 app:app
   ```
6. Open `http://<EC2-PUBLIC-IP>:5000` in your browser!
7. View live backend logs in **Amazon CloudWatch** -> **Logs** -> **Log groups** -> `/capturemoments/application`.

---

## 7. Running Locally (College Demo / Development Mode)

When running on your local laptop without AWS credentials configured, `app.py` (`STORAGE_MODE=auto`) automatically detects that DynamoDB is unreachable and falls back cleanly to a local JSON datastore (`capturemoments_local_data.json`), preserving full functionality for demonstration:

```bash
pip install -r requirements.txt
python app.py
```

Then open `http://127.0.0.1:5000`.

### Demonstration Login Accounts (Seeded Automatically — Login via Email or +91 Mobile)

| Role | Name | Email | Mobile Number | Password |
| :--- | :--- | :--- | :--- | :--- |
| **Customer** | Rohan Verma | `rohan.verma@example.in` | `+91 9849011223` | `Demo@123` |
| **Customer** | Priya Nair | `priya.nair@example.in` | `+91 9900123456` | `Demo@123` |
| **Photographer** | Arjun Rao | `arjun.rao@capturemoments.in` | `+91 9848022334` | `Photo@123` |
| **Photographer** | Meera Krishnan | `meera.krishnan@capturemoments.in` | `+91 9840133445` | `Photo@123` |
| **Admin** | Sriram Potnuru | `admin@capturemoments.in` | `+91 8309218534` | `Admin@123` |
