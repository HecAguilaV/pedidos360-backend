import json
import os
import time
import urllib.request
import boto3
from botocore.exceptions import ClientError

CONNECTIONS_TABLE = os.environ.get("CONNECTIONS_TABLE", "ConexionesWebSocket")
METRICS_URL = os.environ.get(
    "METRICS_URL",
    "https://0uaxmvlwf2.execute-api.us-east-1.amazonaws.com/api/v1/analytics/metrics",
)
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(CONNECTIONS_TABLE)


def fetch_metrics_snapshot():
    req = urllib.request.Request(METRICS_URL, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=3) as resp:
        return resp.read()


def lambda_handler(event, context):
    rc = event.get("requestContext", {})
    route_key = rc.get("routeKey", "$default")
    connection_id = rc.get("connectionId")
    query_params = event.get("queryStringParameters") or {}
    client_id = query_params.get("clientId", "web-client")

    if not connection_id:
        return {"statusCode": 400, "body": "Missing connectionId"}

    if route_key == "$connect":
        table.put_item(
            Item={
                "connectionId": connection_id,
                "clientId": client_id,
                "connectedAt": int(time.time() * 1000),
            }
        )
        return {"statusCode": 200, "body": "Connected"}

    if route_key == "$disconnect":
        table.delete_item(Key={"connectionId": connection_id})
        return {"statusCode": 200, "body": "Disconnected"}

    # $default: allow client to request an immediate snapshot or ping
    domain = rc.get("domainName")
    stage = rc.get("stage")
    if domain and stage:
        try:
            body_raw = event.get("body") or "{}"
            body = json.loads(body_raw) if isinstance(body_raw, str) else {}
            action = body.get("action", "snapshot")
            endpoint_url = f"https://{domain}/{stage}"
            apigw = boto3.client("apigatewaymanagementapi", endpoint_url=endpoint_url)
            if action == "ping":
                apigw.post_to_connection(
                    ConnectionId=connection_id,
                    Data=json.dumps({"type": "pong", "timestamp": int(time.time() * 1000)}).encode("utf-8"),
                )
            else:
                payload = fetch_metrics_snapshot()
                apigw.post_to_connection(ConnectionId=connection_id, Data=payload)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "GoneException":
                table.delete_item(Key={"connectionId": connection_id})
        except Exception as exc:
            print(f"[mensajero] $default warning: {exc}")

    return {"statusCode": 200, "body": "OK"}
