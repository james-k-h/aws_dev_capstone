import json
import pytest
from unittest.mock import Mock, patch, MagicMock
from decimal import Decimal
import sys
import os

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../src/order_api"))

import app


@pytest.fixture
def lambda_context():
    """Mock Lambda context"""
    context = Mock()
    context.function_name = "test-function"
    context.memory_limit_in_mb = 512
    context.invoked_function_arn = (
        "arn:aws:lambda:us-east-1:123456789012:function:test-function"
    )
    context.aws_request_id = "test-request-id"
    return context


@pytest.fixture
def mock_env(monkeypatch):
    """Set environment variables"""
    monkeypatch.setenv("ORDERS_TABLE", "test-orders-table")
    monkeypatch.setenv("SNS_TOPIC_ARN", "arn:aws:sns:us-east-1:123456789012:test-topic")


@pytest.fixture
def valid_order_body():
    """Valid order request body"""
    return {
        "customerId": "cust-123",
        "items": [{"productId": "prod-1", "quantity": 2, "price": 29.99}],
        "total": 59.98,
    }


class TestCreateOrder:
    """Tests for create_order function"""

    @patch("app.table")
    @patch("app.sns")
    def test_create_order_success(
        self, mock_sns, mock_table, mock_env, lambda_context, valid_order_body
    ):
        """Test successful order creation"""
        # Arrange
        event = {
            "httpMethod": "POST",
            "path": "/orders",
            "body": json.dumps(valid_order_body),
        }

        mock_table.put_item = Mock()
        mock_sns.publish = Mock()

        # Act
        response = app.lambda_handler(event, lambda_context)

        # Assert
        assert response["statusCode"] == 201
        body = json.loads(response["body"])
        assert "orderId" in body
        assert body["customerId"] == "cust-123"
        assert body["status"] == "PENDING"
        mock_table.put_item.assert_called_once()
        mock_sns.publish.assert_called_once()

    @patch("app.table")
    def test_create_order_missing_customer_id(
        self, mock_table, mock_env, lambda_context
    ):
        """Test order creation with missing customerId"""
        # Arrange
        event = {
            "httpMethod": "POST",
            "path": "/orders",
            "body": json.dumps(
                {
                    "items": [{"productId": "prod-1", "quantity": 1, "price": 10}],
                    "total": 10,
                }
            ),
        }

        # Act
        response = app.lambda_handler(event, lambda_context)

        # Assert
        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body
        assert "customerId" in body["error"]

    @patch("app.table")
    def test_create_order_invalid_items(self, mock_table, mock_env, lambda_context):
        """Test order creation with invalid items"""
        # Arrange
        event = {
            "httpMethod": "POST",
            "path": "/orders",
            "body": json.dumps({"customerId": "cust-123", "items": [], "total": 0}),
        }

        # Act
        response = app.lambda_handler(event, lambda_context)

        # Assert
        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body

    def test_create_order_invalid_json(self, mock_env, lambda_context):
        """Test order creation with invalid JSON"""
        # Arrange
        event = {"httpMethod": "POST", "path": "/orders", "body": "invalid json"}

        # Act
        response = app.lambda_handler(event, lambda_context)

        # Assert
        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "Invalid JSON" in body["error"]


class TestGetOrder:
    """Tests for get_order function"""

    @patch("app.table")
    def test_get_order_success(self, mock_table, mock_env, lambda_context):
        """Test successful order retrieval"""
        # Arrange
        order_id = "order-123"
        event = {
            "httpMethod": "GET",
            "path": f"/orders/{order_id}",
            "pathParameters": {"orderId": order_id},
        }

        mock_table.get_item = Mock(
            return_value={
                "Item": {
                    "orderId": order_id,
                    "customerId": "cust-123",
                    "status": "PENDING",
                    "total": Decimal("59.98"),
                }
            }
        )

        # Act
        response = app.lambda_handler(event, lambda_context)

        # Assert
        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        assert body["orderId"] == order_id
        assert body["customerId"] == "cust-123"

    @patch("app.table")
    def test_get_order_not_found(self, mock_table, mock_env, lambda_context):
        """Test order retrieval when order doesn't exist"""
        # Arrange
        order_id = "nonexistent-order"
        event = {
            "httpMethod": "GET",
            "path": f"/orders/{order_id}",
            "pathParameters": {"orderId": order_id},
        }

        mock_table.get_item = Mock(return_value={})

        # Act
        response = app.lambda_handler(event, lambda_context)

        # Assert
        assert response["statusCode"] == 404
        body = json.loads(response["body"])
        assert "not found" in body["error"].lower()


class TestValidation:
    """Tests for validation functions"""

    def test_validate_order_input_valid(self, valid_order_body):
        """Test validation with valid input"""
        result = app.validate_order_input(valid_order_body)
        assert result is None

    def test_validate_order_input_missing_total(self):
        """Test validation with missing total"""
        invalid_body = {
            "customerId": "cust-123",
            "items": [{"productId": "prod-1", "quantity": 1, "price": 10}],
        }
        result = app.validate_order_input(invalid_body)
        assert result is not None
        assert "total" in result

    def test_validate_order_input_negative_price(self):
        """Test validation with negative price"""
        invalid_body = {
            "customerId": "cust-123",
            "items": [{"productId": "prod-1", "quantity": 1, "price": -10}],
            "total": 10,
        }
        result = app.validate_order_input(invalid_body)
        assert result is not None
        assert "price" in result
