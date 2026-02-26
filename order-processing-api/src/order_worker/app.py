import json
import os
import hashlib
from datetime import datetime
from decimal import Decimal
import boto3
from aws_xray_sdk.core import xray_recorder
from aws_xray_sdk.core import patch_all

# Patch AWS SDK
patch_all()

# Initialize AWS clients
dynamodb = boto3.resource("dynamodb")

# Environment variables
ORDERS_TABLE = os.environ["ORDERS_TABLE"]

# DynamoDB table
table = dynamodb.Table(ORDERS_TABLE)

# In-memory cache for idempotency (for demonstration - use DynamoDB in production)
processed_messages = set()


def lambda_handler(event, context):
    """
    Main Lambda handler for Order Worker
    Processes messages from SQS queue
    """
    print(f"Processing batch of {len(event['Records'])} messages")

    # Track processing results
    success_count = 0
    failure_count = 0

    for record in event["Records"]:
        try:
            # Process each message
            if process_message(record):
                success_count += 1
            else:
                failure_count += 1
        except Exception as e:
            print(f"Error processing message: {str(e)}")
            failure_count += 1
            # Re-raise to trigger SQS retry mechanism
            raise

    print(
        f"Batch processing complete. Success: {success_count}, Failures: {failure_count}"
    )

    return {
        "statusCode": 200,
        "body": json.dumps({"processed": success_count, "failed": failure_count}),
    }


@xray_recorder.capture("process_message")
def process_message(record):
    """
    Process a single SQS message
    Returns True if successful, False otherwise
    """
    try:
        # Extract message details
        message_id = record["messageId"]
        receipt_handle = record["receiptHandle"]
        body = json.loads(record["body"])

        print(f"Processing message: {message_id}")

        # Check for idempotency
        if is_duplicate_message(message_id):
            print(f"Duplicate message detected: {message_id}")
            return True

        # Parse the event
        if "eventType" not in body or body["eventType"] != "OrderCreated":
            print(f"Unknown event type: {body.get('eventType')}")
            return False

        order_data = body.get("data", {})
        order_id = order_data.get("orderId")

        if not order_id:
            print("Missing orderId in event data")
            return False

        # Process the order
        success = process_order(order_id, order_data)

        if success:
            # Mark message as processed
            mark_as_processed(message_id)

        return success

    except json.JSONDecodeError as e:
        print(f"Invalid JSON in message: {str(e)}")
        return False
    except Exception as e:
        print(f"Error processing message: {str(e)}")
        raise


@xray_recorder.capture("process_order")
def process_order(order_id, order_data):
    """
    Process the order - simulate business logic
    Updates order status in DynamoDB
    """
    try:
        print(f"Processing order: {order_id}")

        # Simulate order processing logic
        # In a real application, this might include:
        # - Inventory check
        # - Payment processing
        # - Shipping arrangement
        # - External API calls

        # For this demo, we'll simulate processing time and update status
        import time

        time.sleep(0.5)  # Simulate processing

        # Determine new status (simulate success/failure)
        # In production, this would be based on actual business logic
        new_status = "PROCESSING"

        # Update order in DynamoDB
        timestamp = datetime.utcnow().isoformat()

        response = table.update_item(
            Key={"orderId": order_id},
            UpdateExpression="SET #status = :status, updatedAt = :timestamp, processedAt = :timestamp",
            ExpressionAttributeNames={"#status": "status"},
            ExpressionAttributeValues={
                ":status": new_status,
                ":timestamp": timestamp,
                ":current_status": "PENDING",
            },
            ConditionExpression="#status = :current_status",
            ReturnValues="ALL_NEW",
        )

        print(f"Order {order_id} updated to {new_status}")

        # Additional processing could trigger more events
        # For example, send confirmation email, update inventory, etc.

        return True

    except dynamodb.meta.client.exceptions.ConditionalCheckFailedException:
        print(f"Order {order_id} already processed or status mismatch")
        return True  # Consider it successful to avoid retries
    except Exception as e:
        print(f"Error processing order {order_id}: {str(e)}")
        return False


def is_duplicate_message(message_id):
    """
    Check if message has already been processed (idempotency check)

    In production, use DynamoDB with TTL for persistent idempotency:
    - Store message_id with timestamp in DynamoDB
    - Set TTL to expire records after processing window
    - Query before processing each message
    """
    return message_id in processed_messages


def mark_as_processed(message_id):
    """
    Mark message as processed for idempotency

    In production, store in DynamoDB:
    - Table: ProcessedMessages
    - Key: messageId
    - Attributes: processedAt, ttl (for automatic cleanup)
    """
    processed_messages.add(message_id)

    # Limit cache size (simple implementation)
    if len(processed_messages) > 1000:
        processed_messages.clear()


def calculate_message_hash(record):
    """
    Calculate hash of message for idempotency
    Useful when message IDs might not be unique across retries
    """
    body = record["body"]
    return hashlib.sha256(body.encode()).hexdigest()
