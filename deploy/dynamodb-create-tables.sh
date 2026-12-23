#!/usr/bin/env bash
# Creates all Amazon DynamoDB tables required by Travel Go using AWS CLI.
# Usage: AWS_REGION=us-east-1 bash deploy/dynamodb-create-tables.sh

set -euo pipefail

REGION="${AWS_REGION:-us-east-1}"
echo "Creating Travel Go DynamoDB tables in region: ${REGION}"

# 1. TravelGo_Users (PK: user_id, GSI: email-index)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${DYNAMODB_USERS_TABLE:-TravelGo_Users}" \
  --attribute-definitions \
      AttributeName=user_id,AttributeType=S \
      AttributeName=email,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName": "email-index",
      "KeySchema": [{"AttributeName": "email", "KeyType": "HASH"}],
      "Projection": {"ProjectionType": "ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST

# 2. TravelGo_Listings (PK: listing_id)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${DYNAMODB_LISTINGS_TABLE:-TravelGo_Listings}" \
  --attribute-definitions AttributeName=listing_id,AttributeType=S \
  --key-schema AttributeName=listing_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

# 3. TravelGo_Bookings (PK: user_id, SK: booking_id)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${DYNAMODB_BOOKINGS_TABLE:-TravelGo_Bookings}" \
  --attribute-definitions \
      AttributeName=user_id,AttributeType=S \
      AttributeName=booking_id,AttributeType=S \
  --key-schema \
      AttributeName=user_id,KeyType=HASH \
      AttributeName=booking_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

# 4. TravelGo_Reviews (PK: listing_id, SK: review_id)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${DYNAMODB_REVIEWS_TABLE:-TravelGo_Reviews}" \
  --attribute-definitions \
      AttributeName=listing_id,AttributeType=S \
      AttributeName=review_id,AttributeType=S \
  --key-schema \
      AttributeName=listing_id,KeyType=HASH \
      AttributeName=review_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

# 5. TravelGo_Notifications (PK: user_id, SK: notification_id)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${DYNAMODB_NOTIFICATIONS_TABLE:-TravelGo_Notifications}" \
  --attribute-definitions \
      AttributeName=user_id,AttributeType=S \
      AttributeName=notification_id,AttributeType=S \
  --key-schema \
      AttributeName=user_id,KeyType=HASH \
      AttributeName=notification_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

echo "Waiting for tables to become ACTIVE..."
for tbl in \
  "${DYNAMODB_USERS_TABLE:-TravelGo_Users}" \
  "${DYNAMODB_LISTINGS_TABLE:-TravelGo_Listings}" \
  "${DYNAMODB_BOOKINGS_TABLE:-TravelGo_Bookings}" \
  "${DYNAMODB_REVIEWS_TABLE:-TravelGo_Reviews}" \
  "${DYNAMODB_NOTIFICATIONS_TABLE:-TravelGo_Notifications}"; do
  aws dynamodb wait table-exists --region "${REGION}" --table-name "${tbl}"
  echo "  -> ${tbl} is ACTIVE"
done

echo "Done! All Travel Go DynamoDB tables are ready."
