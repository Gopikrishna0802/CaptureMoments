# CaptureMoments

> *"Every picture tells a story. Let us help you capture yours."*

CaptureMoments is a luxury-styled, responsive photographer discovery and booking web platform built for Indian users using **Python Flask**, **HTML/CSS/JS** (self-contained in `templates/`), and **AWS** (**Amazon EC2, Amazon DynamoDB, Amazon SNS, AWS IAM, and Amazon CloudWatch**).

## Key Features

- **Three User Portals:** Customer, Photographer, and Admin dashboards.
- **Email & Indian Mobile (`+91`) Auth:** Register and sign in using either Email ID or `+91` Indian mobile number, with 1-second temporary password visibility toggles and hashed passwords.
- **Registered Email OTP Forgot Password:** Self-service password reset across all three portals (`Customer`, `Photographer`, `Admin`) after verifying the email is registered.
- **Smart Search & Side-by-Side Comparison:** Filter by Indian city, event category, style, date availability, INR budget, duration (4hr / 9hr), experience, and star rating.
- **Daily Booking Capacity Rule:** Enforces a maximum of **3 confirmed shoots per photographer per day** in the backend (`Cancelled` and `Rejected` bookings do not consume capacity).
- **Verified Reviews:** Only customers with `Completed` bookings can submit 1–5 star reviews (one per booking), with Admin moderation and automatic average rating recalculation.
- **Indian Localization:** INR (`₹`) formatting, `+91` mobile validation, `DD-MM-YYYY` dates, and Indian cities (Hyderabad, Bengaluru, Chennai, Mumbai, Vijayawada, Tirupati, etc.).

## Quick Start (Local Demo Mode)

```powershell
pip install -r requirements.txt
py app.py
```

Open `http://127.0.0.1:5000` in your browser. See [DOCUMENTATION.md](DOCUMENTATION.md) for DynamoDB table setup, IAM roles, SNS, CloudWatch, and EC2 deployment instructions.
