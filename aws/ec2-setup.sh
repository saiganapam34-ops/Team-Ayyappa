#!/usr/bin/env bash
# Amazon EC2 deployment script for Blissfull Abodes (Amazon Linux 2023 / Ubuntu 22.04+)
# Prerequisites:
#   - EC2 instance launched with IAM Instance Profile attached (see aws/iam-policy.json)
#   - Security Group allowing inbound TCP 80/443 (or 5000 for direct testing)
#   - DynamoDB tables & SNS topic provisioned via aws/create-dynamodb-tables.sh
set -euo pipefail

APP_DIR="/opt/blissfull-abodes"
cd "${APP_DIR}"

# Install Python 3 & venv if missing
if command -v dnf >/dev/null 2>&1; then
  sudo dnf install -y python3 python3-pip nginx
elif command -v apt-get >/dev/null 2>&1; then
  sudo apt-get update -y
  sudo apt-get install -y python3 python3-venv python3-pip nginx
fi

python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

# Copy .env.example to .env if not already configured
if [ ! -f .env ]; then
  cp .env.example .env
  echo "IMPORTANT: Edit ${APP_DIR}/.env with APP_MODE=aws, AWS_REGION, table names, SNS_TOPIC_ARN, and a strong FLASK_SECRET_KEY."
fi

# Create systemd service for Gunicorn
sudo tee /etc/systemd/system/blissfull-abodes.service > /dev/null <<EOF
[Unit]
Description=Blissfull Abodes Hotel Booking Flask App
After=network.target

[Service]
User=$(whoami)
WorkingDirectory=${APP_DIR}
EnvironmentFile=${APP_DIR}/.env
ExecStart=${APP_DIR}/.venv/bin/gunicorn --workers 3 --bind 127.0.0.1:5000 app:app
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now blissfull-abodes
sudo systemctl status blissfull-abodes --no-pager

echo "Configure Nginx reverse proxy from port 80 -> http://127.0.0.1:5000 to serve publicly."
