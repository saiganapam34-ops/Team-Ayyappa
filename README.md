# BLISSFULL ABODES — Luxury Hotel & Resort Booking System

A full-stack hotel and boutique resort reservation platform engineered with **Python, Flask, Boto3, HTML5, CSS3, JavaScript**, and **Amazon Web Services (DynamoDB, SNS, IAM, EC2)**.

---

## 1. Project Overview

**Blissfull Abodes** allows travelers to explore curated boutique suites, villas, and heritage sanctuaries across **Udaipur, Goa, Jaipur, and Coorg**, check real-time date availability, calculate transparent pricing with GST and optional luxury add-ons, manage reservations, and submit verified guest reviews. Hotel administrators manage inventory, reservation lifecycles, reviews, analytics, and notification logs through a dedicated Admin Console.

The entire backend application lives inside a single clean Flask module (`app.py`) with two cleanly separated runtime modes:
- **Local Demo Mode (`APP_MODE=local`)**: Persists all records to `instance/demo_data.json` across restarts and simulates Amazon SNS notifications with full audit logging.
- **AWS Cloud Mode (`APP_MODE=aws`)**: Uses Boto3 with the default credential provider chain (IAM Role / EC2 Instance Profile) to persist data in **Amazon DynamoDB** and publish live alerts to **Amazon SNS**.

---

## 2. Problem Statement

*blissfull abodes hotel booking system* — Build a secure, scalable, domain-specific hotel reservation web application enabling online room discovery, date-overlap prevention, dynamic pricing, reservation modification/cancellation, review management, admin operations, and event-driven guest notifications powered by AWS.

---

## 3. Key Features

- **Editorial Luxury UI**: Fully responsive hospitality design across desktop, tablet, and mobile.
- **Room Discovery & Live Availability**: Filter by destination, category, price, guest count, amenities, search keyword, and check-in/check-out date availability.
- **Overlap Prevention & Dynamic GST Pricing**: Server-side conflict checks prevent double-booking; live pricing computes nights, curated add-ons (breakfast, airport transfer, spa credit, candlelight dinner, late checkout), and Indian hospitality GST slabs (`12%` ≤ ₹7,500/night, `18%` > ₹7,500/night).
- **Guest Portal (`/my-bookings`)**: View upcoming/past/cancelled reservations, modify dates/add-ons/guests, cancel bookings with refund status, print receipts, and inspect booking notification history.
- **Verified Guest Reviews**: Submit and delete room reviews backed by DynamoDB composite keys (`room_id` + `review_id`) with automatic rating recalculation.
- **Admin Operations Console (`/admin`)**: Live KPI dashboard, revenue-by-destination & status charts, full Room CRUD, Booking lifecycle transitions (`confirmed` → `checked_in` → `checked_out` / `cancelled`), review moderation, SNS log viewer, and test SNS alert trigger.
- **Role-Based Authentication**: Session-based authentication using Werkzeug password hashing (`guest` vs `admin`).
- **Event-Driven SNS Notifications**: Fires structured alerts on `USER_WELCOME`, `BOOKING_CONFIRMED`, `BOOKING_MODIFIED`, `BOOKING_CANCELLED`, `GUEST_CHECKIN`, `GUEST_CHECKOUT`, `REVIEW_POSTED`, `ROOM_STATUS_ALERT`, and `SYSTEM_TEST`.

---

## 4. Technology Stack

| Layer | Technology |
|---|---|
| Backend | Python 3.11+, Flask 3.0, Gunicorn |
| AWS SDK | Boto3 / Botocore |
| Database | Amazon DynamoDB (5 tables, On-Demand billing) / Local JSON (`instance/demo_data.json`) |
| Notifications | Amazon SNS / Local simulated notification log |
| Hosting | Amazon EC2 (Linux + systemd + Nginx) |
| Access Management | AWS IAM Roles & EC2 Instance Profiles (least privilege) |
| Frontend | HTML5, CSS3, Vanilla JavaScript (Fetch API) |

---

## 5. Project Folder Structure

```text
blissfull-abodes/
├── app.py                        # Complete single-file Flask backend (routes, CRUD, DynamoDB, SNS, Local mode)
├── requirements.txt              # Python dependencies
├── .env.example                  # Non-secret environment variable template
├── .gitignore                    # Git ignore rules
├── README.md                     # Architecture, setup & AWS EC2 deployment guide
├── aws/
│   ├── iam-policy.json           # Least-privilege IAM policy for DynamoDB & SNS
│   ├── create-dynamodb-tables.sh # AWS CLI script to provision all 5 tables + SNS topic
│   └── ec2-setup.sh              # Amazon EC2 bootstrap script (venv, Gunicorn, systemd)
├── templates/
│   ├── base.html                 # Shared navigation bar, mode badge & footer
│   ├── index.html                # Editorial landing page & availability search
│   ├── rooms.html                # Filterable rooms & suites catalog
│   ├── room_detail.html          # Suite details, live calculator, booking form & reviews
│   ├── my_bookings.html          # Guest portal (reservations, modify, cancel, receipt, alerts)
│   ├── admin.html                # Admin operations console & SNS activity log
│   ├── login.html                # Sign-in page (with local demo quick-fill)
│   ├── register.html             # Guest registration page
│   └── 404.html                  # Branded error page
├── static/
│   ├── css/style.css             # Complete responsive design system
│   ├── js/script.js              # API client, toast notifications, modals & card renderer
│   └── images/                   # Curated luxury hotel & suite photography
└── instance/
    └── demo_data.json            # Persistent local demo store (auto-created on first run)
```

---

## 6. Application Architecture

```text
[ Guest / Admin Browser ]
           │ HTTPS / HTTP
           ▼
[ Amazon EC2: Nginx → Gunicorn → Flask (app.py) ]
           │
           │  IAM Instance Profile (Zero hardcoded AWS keys)
           ├──► [ Amazon DynamoDB ]  (Rooms, Bookings, Users, Reviews, Notifications)
           └──► [ Amazon SNS Topic ] (Booking confirmations, status updates, review alerts)
```

In **Local Demo Mode**, `LocalJSONStore` seamlessly replaces `DynamoDBStore` and writes atomically to `instance/demo_data.json`, while `NotificationService` simulates SNS delivery and records every event in the same schema.

---

## 7. Amazon DynamoDB Table Design

All table names are configurable via environment variables and use `PAY_PER_REQUEST` billing.

| Table Name (Env Var) | Partition Key (PK) | Sort Key (SK) | Global Secondary Indexes (GSIs) | Purpose |
|---|---|---|---|---|
| `BlissfullAbodes_Rooms` (`DDB_ROOMS_TABLE`) | `room_id` (S) | — | `CategoryIndex` (PK: `category`, SK: `price_per_night`) | Suites, pricing, amenities, ratings, status |
| `BlissfullAbodes_Bookings` (`DDB_BOOKINGS_TABLE`) | `booking_id` (S) | — | `UserBookingsIndex` (PK: `user_id`, SK: `created_at`), `RoomAvailabilityIndex` (PK: `room_id`, SK: `check_in`) | Reservations, dates, add-ons, GST totals, payment status |
| `BlissfullAbodes_Users` (`DDB_USERS_TABLE`) | `user_id` (S) | — | `EmailIndex` (PK: `email`) | Guest & admin accounts (hashed passwords) |
| `BlissfullAbodes_Reviews` (`DDB_REVIEWS_TABLE`) | `room_id` (S) | `review_id` (S) | — | Verified guest ratings & feedback per room |
| `BlissfullAbodes_Notifications` (`DDB_NOTIFICATIONS_TABLE`) | `notification_id` (S) | — | — | Audit log of SNS / simulated notifications |

### Creating Tables & SNS Topic via AWS CLI

```bash
export AWS_REGION=ap-south-1
chmod +x aws/create-dynamodb-tables.sh
./aws/create-dynamodb-tables.sh
```

---

## 8. AWS IAM Role & Least-Privilege Policy

1. Open **AWS IAM → Policies → Create Policy** and paste [`aws/iam-policy.json`](aws/iam-policy.json) (replace `${AWS_REGION}` and `${AWS_ACCOUNT_ID}` with your actual region and 12-digit account ID).
2. Create an **IAM Role** for **EC2** (e.g., `BlissfullAbodes-EC2-Role`) and attach this policy.
3. Attach the role as the **Instance Profile** on your EC2 instance.
4. **Never** create or hardcode `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` inside the code or frontend. Boto3 automatically retrieves temporary credentials from the EC2 instance metadata service (IMDSv2).

---

## 9. Amazon SNS Topic Configuration

1. Create a standard SNS topic named `BlissfullAbodes-Notifications` (done automatically by `aws/create-dynamodb-tables.sh`).
2. Add **Email** subscriptions for hotel operations and test guest emails, then confirm them via the AWS confirmation email.
3. Copy the Topic ARN into `SNS_TOPIC_ARN` in `.env`.
4. Events published automatically:
   - `USER_WELCOME`
   - `BOOKING_CONFIRMED`
   - `BOOKING_MODIFIED`
   - `BOOKING_CANCELLED`
   - `GUEST_CHECKIN`
   - `GUEST_CHECKOUT`
   - `REVIEW_POSTED`
   - `ROOM_STATUS_ALERT`
   - `SYSTEM_TEST`

---

## 10. Environment Variable Configuration

Copy `.env.example` to `.env` (non-secret values only):

```env
APP_MODE=local                  # Set to "aws" on EC2
FLASK_SECRET_KEY=<random-hex>   # Generate via: python -c "import secrets; print(secrets.token_hex(32))"
FLASK_DEBUG=false
PORT=5000
AWS_REGION=ap-south-1
DDB_ROOMS_TABLE=BlissfullAbodes_Rooms
DDB_BOOKINGS_TABLE=BlissfullAbodes_Bookings
DDB_USERS_TABLE=BlissfullAbodes_Users
DDB_REVIEWS_TABLE=BlissfullAbodes_Reviews
DDB_NOTIFICATIONS_TABLE=BlissfullAbodes_Notifications
SNS_TOPIC_ARN=arn:aws:sns:ap-south-1:<ACCOUNT_ID>:BlissfullAbodes-Notifications
```

---

## 11. Local Installation & Execution

### Windows (PowerShell)
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python app.py
```

### Linux / macOS
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python app.py
```

Open **http://127.0.0.1:5000** in your browser.

### Pre-Seeded Local Demo Accounts
- **Guest Account**: `guest@blissfullabodes.com` / `Guest@123`
- **Admin Account**: `admin@blissfullabodes.com` / `Admin@123`

---

## 12. AWS EC2 Deployment Steps

1. Launch an **Amazon Linux 2023** or **Ubuntu 22.04+** EC2 instance (`t3.small` recommended).
2. Attach the `BlissfullAbodes-EC2-Role` IAM Instance Profile.
3. Configure Security Group inbound rules: `TCP 22` (your IP), `TCP 80` (HTTP), `TCP 443` (HTTPS).
4. SSH into the instance, clone/copy this project to `/opt/blissfull-abodes`, and run:
   ```bash
   chmod +x aws/ec2-setup.sh
   ./aws/ec2-setup.sh
   ```
5. Update `/opt/blissfull-abodes/.env` with `APP_MODE=aws`, `AWS_REGION`, table names, `SNS_TOPIC_ARN`, and a generated `FLASK_SECRET_KEY`.
6. Restart the service: `sudo systemctl restart blissfull-abodes`.
7. Optionally configure Nginx to proxy port `80` → `http://127.0.0.1:5000` and attach TLS via Let's Encrypt.

---

## 13. Testing Instructions

- **Health Check**: `GET http://127.0.0.1:5000/api/health` verifies active mode (`local` vs `aws`), region, and table bindings.
- **Guest Workflow**: Sign in → Search suites by destination & dates → View suite details → Select add-ons → Confirm reservation → Modify dates → View receipt → Check Notification History → Submit a review → Cancel booking.
- **Admin Workflow**: Sign in as Admin → Check KPI dashboard → Add/Edit/Delete a suite → Update booking status (`confirmed` → `checked_in`) → Trigger Test SNS Alert → Inspect SNS Log.
- **Persistence Check**: Restart `app.py` and confirm newly created bookings, reviews, and rooms remain persisted in `instance/demo_data.json`.
