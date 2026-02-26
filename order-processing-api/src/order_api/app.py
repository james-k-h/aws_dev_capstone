import json
import os
import uuid
from datetime import datetime
from decimal import Decimal
import boto3
from boto3.dynamodb.conditions import Key
from aws_xray_sdk.core import xray_recorder
from aws_xray_sdk.core import patch_all

# Patch AWS SDK
patch_all()

# Initialize AWS clients
dynamodb = boto3.resource("dynamodb")
sns = boto3.client("sns")

# Environment variables
ORDERS_TABLE = os.environ["ORDERS_TABLE"]
SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]

# DynamoDB table
table = dynamodb.Table(ORDERS_TABLE)


class DecimalEncoder(json.JSONEncoder):
    """Helper class to convert DynamoDB Decimal types to JSON"""

    def default(self, obj):
        if isinstance(obj, Decimal):
            return float(obj)
        return super(DecimalEncoder, self).default(obj)


def lambda_handler(event, context):
    """
    Main Lambda handler for Order API
    Handles POST /orders and GET /orders/{orderId}
    """
    print(f"Event: {json.dumps(event)}")

    http_method = event.get("httpMethod")
    path = event.get("path", "")

    try:
        if http_method == "POST" and path == "/orders":
            return create_order(event)
        elif http_method == "GET" and path.startswith("/orders/"):
            return get_order(event)
        else:
            return response(404, {"error": "Not found"})

    except Exception as e:
        print(f"Error: {str(e)}")
        return response(500, {"error": "Internal server error", "message": str(e)})


@xray_recorder.capture("create_order")
def create_order(event):
    """
    Create a new order
    POST /orders
    Body: {
        "customerId": "string",
        "items": [{"productId": "string", "quantity": number, "price": number}],
        "total": number
    }
    """
    try:
        # Parse request body
        body = json.loads(event.get("body", "{}"))

        # Validate input
        validation_error = validate_order_input(body)
        if validation_error:
            return response(400, {"error": validation_error})

        # Generate order ID
        order_id = str(uuid.uuid4())
        timestamp = datetime.utcnow().isoformat()

        # Create order object
        order = {
            "orderId": order_id,
            "customerId": body["customerId"],
            "items": body["items"],
            "total": Decimal(str(body["total"])),
            "status": "PENDING",
            "createdAt": timestamp,
            "updatedAt": timestamp,
        }

        # Store in DynamoDB
        table.put_item(Item=order)
        print(f"Order created: {order_id}")

        # Publish event to SNS
        publish_order_event(order)

        # Return response
        return response(201, order, DecimalEncoder)

    except json.JSONDecodeError:
        return response(400, {"error": "Invalid JSON in request body"})
    except Exception as e:
        print(f"Error creating order: {str(e)}")
        raise


@xray_recorder.capture("get_order")
def get_order(event):
    """
    Get order by ID
    GET /orders/{orderId}
    """
    try:
        # Extract order ID from path
        order_id = event["pathParameters"]["orderId"]

        # Query DynamoDB
        result = table.get_item(Key={"orderId": order_id})

        if "Item" not in result:
            return response(404, {"error": "Order not found"})

        order = result["Item"]
        return response(200, order, DecimalEncoder)

    except Exception as e:
        print(f"Error getting order: {str(e)}")
        raise


def validate_order_input(body):
    """
    Validate order creation input
    Returns error message if invalid, None if valid
    """
    if not body:
        return "Request body is required"

    if "customerId" not in body or not body["customerId"]:
        return "customerId is required"

    if (
        "items" not in body
        or not isinstance(body["items"], list)
        or len(body["items"]) == 0
    ):
        return "items array is required and must contain at least one item"

    # Validate each item
    for idx, item in enumerate(body["items"]):
        if "productId" not in item:
            return f"items[{idx}].productId is required"
        if (
            "quantity" not in item
            or not isinstance(item["quantity"], (int, float))
            or item["quantity"] <= 0
        ):
            return f"items[{idx}].quantity must be a positive number"
        if (
            "price" not in item
            or not isinstance(item["price"], (int, float))
            or item["price"] < 0
        ):
            return f"items[{idx}].price must be a non-negative number"

    if (
        "total" not in body
        or not isinstance(body["total"], (int, float))
        or body["total"] <= 0
    ):
        return "total must be a positive number"

    return None


@xray_recorder.capture("publish_order_event")
def publish_order_event(order):
    """
    Publish OrderCreated event to SNS
    """
    try:
        # Convert Decimal to float for JSON serialization
        event_data = json.loads(json.dumps(order, cls=DecimalEncoder))

        message = {
            "eventType": "OrderCreated",
            "timestamp": datetime.utcnow().isoformat(),
            "data": event_data,
        }

        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Message=json.dumps(message),
            Subject="OrderCreated",
            MessageAttributes={
                "eventType": {"DataType": "String", "StringValue": "OrderCreated"},
                "orderId": {"DataType": "String", "StringValue": order["orderId"]},
            },
        )

        print(f"Event published for order: {order['orderId']}")

    except Exception as e:
        print(f"Error publishing event: {str(e)}")
        # Don't fail the request if event publishing fails
        # In production, you might want to retry or use a fallback mechanism


def response(status_code, body, json_encoder=None):
    """
    Create API Gateway response
    """
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Headers": "Content-Type",
            "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
        },
        "body": json.dumps(body, cls=json_encoder),
    }
