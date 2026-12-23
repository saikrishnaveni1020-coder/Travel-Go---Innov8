# Travel Go — Cloud-Based Travel Booking Platform

**Travel Go** is a full-stack, responsive, cloud-native travel booking platform built with **Python + Flask**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM Roles**, and **Amazon EC2**.

Travelers can search and book **Flights**, **Hotels & Resorts**, and **Curated Holiday Packages** with live seat/room inventory tracking, dynamic tier & promo code pricing, PNR e-ticket vouchers, saved wishlists, verified traveler reviews, and instant booking/status/cancellation alerts. Administrators get a full Operations Console for KPIs, catalog CRUD, booking status management, and SNS event logs.

---

## 1. Problem Statement & Domain Analysis

- **Project Name:** Travel Go
- **Problem Statement:** Travel Go cloud based +travel booking platform
- **User Roles:**
  - **Traveler:** Search & filter flights/hotels/packages, calculate live fares with promo codes, book trips with atomic inventory reservation, manage PNR vouchers, modify requests, cancel bookings with refund initiation & inventory restoration, save wishlists, post reviews, receive SNS notifications.
  - **Admin (Operations Manager):** Monitor platform KPIs (revenue, bookings, inventory health, SNS events), perform full CRUD on travel listings, transition booking statuses (`confirmed` → `checked_in` → `completed` / `cancelled`), and inspect cloud runtime status & SNS dispatch logs.

---

## 2. Technology Stack

- **Backend:** Python 3.10+, Flask 3.1, Werkzeug, python-dotenv, Gunicorn (for EC2)
- **AWS SDK:** Boto3 / Botocore (default credential provider chain only — **no hardcoded keys**)
- **Frontend:** HTML5, CSS3 (responsive modern editorial UI), Vanilla JavaScript (Fetch REST APIs)
- **Cloud Database:** Amazon DynamoDB (5 domain-specific tables)
- **Cloud Notifications:** Amazon SNS (topic publishing with structured `MessageAttributes`)
- **Cloud Hosting:** Amazon EC2 (Linux + systemd + Gunicorn)
- **Access Management:** AWS IAM Role + EC2 Instance Profile (least-privilege policy)
- **Local Demo Persistence:** Thread-safe atomic JSON datastore at `instance/demo_data.json` + simulated SNS notification log

---

## 3. Project Folder Structure

```text
TS Recommended Apps/
├── app.py                          # Single-file Flask backend (routes, REST APIs, DynamoDB/Demo stores, SNS)
├── requirements.txt                # Python dependencies
├── .env.example                    # Non-secret environment variable template
├── .gitignore
├── README.md                       # Complete architecture, local run & AWS deployment documentation
├── deploy/
│   ├── iam-policy.json             # Least-privilege IAM policy for DynamoDB & SNS
│   ├── dynamodb-create-tables.sh   # AWS CLI script to provision all 5 DynamoDB tables
│   └── travel-go.service           # systemd unit file for EC2 Gunicorn service
├── templates/
│   ├── base.html                   # Shared header, mode indicator, currency switcher, footer
│   ├── index.html                  # Hero search hub, featured trips, trending destinations, AWS overview
│   ├── explore.html                # Unified live filter & sort catalog (Flights, Hotels, Packages)
│   ├── listing_detail.html         # Rich detail view, fare calculator, booking form, reviews
│   ├── bookings.html               # My Bookings, printable PNR voucher, edit & cancel dialogs
│   ├── saved.html                  # Saved wishlist trips
│   ├── notifications.html          # SNS notification inbox & read status
│   ├── auth.html                   # Sign In / Create Account (+ local demo quick-fill)
│   └── admin.html                  # Admin KPIs, Listings CRUD, Booking manager, SNS dispatch log
├── static/
│   ├── css/
│   │   └── style.css               # Responsive design system (desktop, tablet, mobile)
│   ├── js/
│   │   └── script.js               # REST API client, currency formatter, toasts, modals, card renderer
│   └── images/                     # Local travel imagery
└── instance/
    └── demo_data.json              # Persistent local demo data (auto-seeded on first run)
```

---

## 4. Application Architecture

```text
Browser (HTML5 / CSS3 / JS)
        │  REST JSON APIs (/api/*) & Jinja2 Views
        ▼
Amazon EC2 (Gunicorn + Flask app.py)
   ├── IAM Instance Profile ──► Boto3 Default Credential Chain (zero static keys)
   ├── Repository Layer:
   │      ├── DynamoDBStore   (AWS Mode: APP_MODE=aws)
   │      └── LocalDemoStore  (Demo Mode: instance/demo_data.json)
   └── NotificationService:
          ├── Amazon SNS publish()  (AWS Mode)
          └── Local SNS Simulation  (Demo Mode: stdout + persisted inbox)
```

---

## 5. Amazon DynamoDB Table Design

| Logical Role | Env Variable | Default Table Name | Partition Key | Sort Key | Notes |
| --- | --- | --- | --- | --- | --- |
| Users | `DYNAMODB_USERS_TABLE` | `TravelGo_Users` | `user_id` (S) | — | GSI `email-index` on `email` (S) for fast login lookup |
| Listings | `DYNAMODB_LISTINGS_TABLE` | `TravelGo_Listings` | `listing_id` (S) | — | Conditional `UpdateItem` prevents overbooking (`available_units >= :n`) |
| Bookings | `DYNAMODB_BOOKINGS_TABLE` | `TravelGo_Bookings` | `user_id` (S) | `booking_id` (S) | Single-user query efficient; admin uses paginated scan |
| Reviews | `DYNAMODB_REVIEWS_TABLE` | `TravelGo_Reviews` | `listing_id` (S) | `review_id` (S) | Recomputes average rating & count on new review |
| Notifications | `DYNAMODB_NOTIFICATIONS_TABLE` | `TravelGo_Notifications` | `user_id` (S) | `notification_id` (S) | Descending chronological query via `ScanIndexForward=False` |

To create all 5 tables using AWS CLI (`PAY_PER_REQUEST` on-demand billing):

```bash
export AWS_REGION=us-east-1
bash deploy/dynamodb-create-tables.sh
```

---

## 6. AWS IAM Role & Least-Privilege Policy

1. Never hardcode `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` anywhere.
2. Create an IAM Policy using [`deploy/iam-policy.json`](deploy/iam-policy.json), replacing `YOUR_REGION` and `YOUR_ACCOUNT_ID`.
3. Create an IAM Role (trusted entity: **AWS Service → EC2**), attach that policy, and assign the role as the EC2 **Instance Profile**.
4. Boto3 (`boto3.Session(region_name=AWS_REGION)`) automatically obtains short-lived rotating credentials from the EC2 Instance Metadata Service (IMDSv2).

---

## 7. Amazon SNS Topic Configuration

Event types published by Travel Go:
- `account_welcome` — New traveler registration
- `booking_confirmed` — Completed flight, hotel, or package booking (with PNR & fare total)
- `booking_updated` — Traveler updates phone or special requests
- `trip_status_changed` — Admin updates status (`checked_in`, `completed`)
- `booking_cancelled` — Booking cancelled with refund status and inventory restoration note

Create an SNS topic and subscribe your email/SMS endpoint:

```bash
aws sns create-topic --name TravelGo-Notifications --region us-east-1
# Copy the returned TopicArn into .env as SNS_TOPIC_ARN
aws sns subscribe \
  --topic-arn arn:aws:sns:us-east-1:YOUR_ACCOUNT_ID:TravelGo-Notifications \
  --protocol email \
  --notification-endpoint you@example.com
```

---

## 8. Environment Variables (`.env`)

Copy `.env.example` to `.env` (never commit `.env`):

```env
APP_MODE=demo                  # demo | aws | auto
FLASK_DEBUG=false
PORT=5000
SECRET_KEY=<generate-random-hex-key>

AWS_REGION=us-east-1
DYNAMODB_USERS_TABLE=TravelGo_Users
DYNAMODB_LISTINGS_TABLE=TravelGo_Listings
DYNAMODB_BOOKINGS_TABLE=TravelGo_Bookings
DYNAMODB_REVIEWS_TABLE=TravelGo_Reviews
DYNAMODB_NOTIFICATIONS_TABLE=TravelGo_Notifications
SNS_TOPIC_ARN=arn:aws:sns:us-east-1:YOUR_ACCOUNT_ID:TravelGo-Notifications
```

---

## 9. Local Installation & Execution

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

### Default Local Demo Accounts
- **Traveler:** `traveler@travelgo.demo` / `TravelGo123!`
- **Admin:** `admin@travelgo.demo` / `AdminGo123!`

### Sample Promo Codes
- `TRAVEL10` — 10% off (up to $150, min base fare $100)
- `GOFIRST` — $50 off (min base fare $300)
- `CLOUD15` — 15% off (up to $250, min base fare $400)

---

## 10. Amazon EC2 Deployment Steps

1. **Launch EC2 Instance:** Amazon Linux 2023 (or Ubuntu 22.04+), attach the **IAM Instance Profile** created in Section 6.
2. **Security Group:** Allow inbound TCP `22` (SSH, restricted to your IP) and TCP `5000` (or `80`/`443` via Nginx reverse proxy).
3. **Provision AWS Resources:** Run `deploy/dynamodb-create-tables.sh` and create the SNS topic (Section 7).
4. **Deploy Application:**
   ```bash
   sudo mkdir -p /opt/travel-go && sudo chown $USER:$USER /opt/travel-go
   # Copy repository files to /opt/travel-go
   cd /opt/travel-go
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   cp .env.example .env
   # Edit .env: set APP_MODE=aws, SECRET_KEY, AWS_REGION, SNS_TOPIC_ARN
   ```
5. **Run with systemd + Gunicorn:**
   ```bash
   sudo cp deploy/travel-go.service /etc/systemd/system/travel-go.service
   sudo systemctl daemon-reload
   sudo systemctl enable --now travel-go
   sudo systemctl status travel-go
   ```
6. **Verify Health:**
   ```bash
   curl http://localhost:5000/api/health
   ```
   Confirm `"runtime_mode": "aws"` and `"sns_channel": "aws_sns"`.

---

## 11. Testing Instructions

1. Verify `/api/health` returns `status: "ok"` and active mode.
2. Confirm `/`, `/explore`, `/listings/FLT-101`, and `/auth` load with CSS/JS/images.
3. Sign in as Traveler (`traveler@travelgo.demo`), calculate a fare quote with promo code `TRAVEL10`, create a booking, verify:
   - PNR voucher generated
   - Listing `available_units` decremented
   - SNS notification logged in `/notifications`
4. Restart the server and confirm the booking & notifications persist in `instance/demo_data.json`.
5. Edit booking notes and cancel the booking; verify inventory is restored and refund/cancellation SNS event is recorded.
6. Sign in as Admin (`admin@travelgo.demo`), open `/admin`, test listing create/update/delete, booking status updates, and KPI updates.

> **Important Note:** Local demo mode and automated tests verify full application logic against `instance/demo_data.json` and simulated SNS. Real AWS DynamoDB and SNS integration must be verified after provisioning your AWS tables, SNS topic, and EC2 IAM Instance Profile.
