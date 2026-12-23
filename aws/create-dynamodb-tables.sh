#!/usr/bin/env bash
# Creates all 5 Amazon DynamoDB tables for Blissfull Abodes using PAY_PER_REQUEST billing.
# Run with an AWS identity that has dynamodb:CreateTable permission (never hardcode keys).
set -euo pipefail

REGION="${AWS_REGION:-ap-south-1}"
ROOMS_TABLE="${DDB_ROOMS_TABLE:-BlissfullAbodes_Rooms}"
BOOKINGS_TABLE="${DDB_BOOKINGS_TABLE:-BlissfullAbodes_Bookings}"
USERS_TABLE="${DDB_USERS_TABLE:-BlissfullAbodes_Users}"
REVIEWS_TABLE="${DDB_REVIEWS_TABLE:-BlissfullAbodes_Reviews}"
NOTIFICATIONS_TABLE="${DDB_NOTIFICATIONS_TABLE:-BlissfullAbodes_Notifications}"

echo "Creating DynamoDB tables in region: ${REGION}"

aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${ROOMS_TABLE}" \
  --attribute-definitions \
    AttributeName=room_id,AttributeType=S \
    AttributeName=category,AttributeType=S \
    AttributeName=price_per_night,AttributeType=N \
  --key-schema AttributeName=room_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName": "CategoryIndex",
      "KeySchema": [
        {"AttributeName": "category", "KeyType": "HASH"},
        {"AttributeName": "price_per_night", "KeyType": "RANGE"}
      ],
      "Projection": {"ProjectionType": "ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${BOOKINGS_TABLE}" \
  --attribute-definitions \
    AttributeName=booking_id,AttributeType=S \
    AttributeName=user_id,AttributeType=S \
    AttributeName=room_id,AttributeType=S \
    AttributeName=check_in,AttributeType=S \
    AttributeName=created_at,AttributeType=S \
  --key-schema AttributeName=booking_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName": "UserBookingsIndex",
      "KeySchema": [
        {"AttributeName": "user_id", "KeyType": "HASH"},
        {"AttributeName": "created_at", "KeyType": "RANGE"}
      ],
      "Projection": {"ProjectionType": "ALL"}
    },
    {
      "IndexName": "RoomAvailabilityIndex",
      "KeySchema": [
        {"AttributeName": "room_id", "KeyType": "HASH"},
        {"AttributeName": "check_in", "KeyType": "RANGE"}
      ],
      "Projection": {"ProjectionType": "ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${USERS_TABLE}" \
  --attribute-definitions \
    AttributeName=user_id,AttributeType=S \
    AttributeName=email,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName": "EmailIndex",
      "KeySchema": [
        {"AttributeName": "email", "KeyType": "HASH"}
      ],
      "Projection": {"ProjectionType": "ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${REVIEWS_TABLE}" \
  --attribute-definitions \
    AttributeName=room_id,AttributeType=S \
    AttributeName=review_id,AttributeType=S \
  --key-schema \
    AttributeName=room_id,KeyType=HASH \
    AttributeName=review_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${NOTIFICATIONS_TABLE}" \
  --attribute-definitions \
    AttributeName=notification_id,AttributeType=S \
  --key-schema AttributeName=notification_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

echo "Creating SNS topic BlissfullAbodes-Notifications..."
TOPIC_ARN=$(aws sns create-topic --region "${REGION}" --name "BlissfullAbodes-Notifications" --query TopicArn --output text)
echo "SNS Topic ARN: ${TOPIC_ARN}"
echo "All DynamoDB tables and SNS topic requested. Wait for tables to reach ACTIVE status before switching APP_MODE=aws."
