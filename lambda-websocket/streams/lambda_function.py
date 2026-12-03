import json
import os
import time
import urllib.request
import boto3
from botocore.exceptions import ClientError

CONNECTIONS_TABLE = os.environ.get("CONNECTIONS_TABLE", "ConexionesWebSocket")
WS_CALLBACK_URL = os.environ["WS_CALLBACK_URL"]
METRICS_URL = os.environ.get(
    "METRICS_URL",
    "https://0uaxmvlwf2.execute-api.us-east-1.amazonaws.com/api/v1/analytics/metrics",
)

dynamodb = boto3.resource("dynamodb")
connections_table = dynamodb.Table(CONNECTIONS_TABLE)
apigw = boto3.client("apigatewaymanagementapi", endpoint_url=WS_CALLBACK_URL)


def _fetch_live_snapshot():
    req = urllib.request.Request(METRICS_URL, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=3) as resp:
        return resp.read()


def _fallback_snapshot_from_records(records):
    recent_events = []
    fraud_alerts = []
    for rec in records:
        new_img = rec.get("dynamodb", {}).get("NewImage") or {}
        if "cardMasked" in new_img or "attemptCount" in new_img:
            fraud_alerts.append(
                {
                    "alertId": f"ddb-{int(time.time() * 1000)}",
                    "entityKey": new_img.get("clientId", {}).get("S", "unknown"),
                    "clientId": new_img.get("clientId", {}).get("S", "unknown"),
                    "cardMasked": new_img.get("cardMasked", {}).get("S", "****"),
                    "attemptCount": int(new_img.get("attemptCount", {}).get("N", "4")),
                    "windowSeconds": int(new_img.get("windowSeconds", {}).get("N", "60")),
                    "blockedMinutes": 5,
                    "reason": new_img.get("reason", {}).get("S", "Alerta antifraude DynamoDB Stream"),
                    "timestamp": int(new_img.get("timestamp", {}).get("N", str(int(time.time() * 1000)))),
                }
            )
        elif "itemId" in new_img:
            recent_events.append(
                {
                    "topic": "interacciones-user",
                    "partition": 0,
                    "offset": 0,
                    "key": new_img.get("clientId", {}).get("S", "unknown"),
                    "action": new_img.get("action", {}).get("S", "view"),
                    "itemId": new_img.get("itemId", {}).get("S", "unknown"),
                    "timestamp": int(new_img.get("timestamp", {}).get("N", str(int(time.time() * 1000)))),
                }
            )
    return json.dumps(
        {
            "totalEvents": len(recent_events),
            "totalViews": len(recent_events),
            "totalCartAdds": 0,
            "totalPurchases": 0,
            "totalFraudAlerts": len(fraud_alerts),
            "dynamoDbConnected": True,
            "topProducts": [],
            "recentFraudAlerts": fraud_alerts,
            "recentEvents": recent_events,
            "timestamp": int(time.time() * 1000),
            "source": "aws-dynamodb-stream-fallback",
        }
    ).encode("utf-8")


def _list_connection_ids():
    ids = []
    scan_kwargs = {"ProjectionExpression": "connectionId"}
    while True:
        resp = connections_table.scan(**scan_kwargs)
        for item in resp.get("Items", []):
            cid = item.get("connectionId")
            if cid:
                ids.append(cid)
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        scan_kwargs["ExclusiveStartKey"] = last_key
    return ids


def lambda_handler(event, context):
    records = [
        r for r in event.get("Records", []) if r.get("eventName") in ("INSERT", "MODIFY")
    ]
    if not records:
        return {"statusCode": 200, "broadcasted": 0}

    connection_ids = _list_connection_ids()
    if not connection_ids:
        return {"statusCode": 200, "broadcasted": 0, "reason": "no_active_connections"}

    try:
        payload = _fetch_live_snapshot()
    except Exception as exc:
        print(f"[streams] metrics fetch failed, using stream fallback: {exc}")
        payload = _fallback_snapshot_from_records(records)

    sent = 0
    stale = 0
    for cid in connection_ids:
        try:
            apigw.post_to_connection(ConnectionId=cid, Data=payload)
            sent += 1
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code == "GoneException":
                stale += 1
                connections_table.delete_item(Key={"connectionId": cid})
            else:
                print(f"[streams] error posting to {cid}: {exc}")
        except Exception as exc:
            print(f"[streams] unexpected error posting to {cid}: {exc}")

    print(f"[streams] records={len(records)} sent={sent} stale_cleaned={stale}")
    return {"statusCode": 200, "broadcasted": sent, "staleCleaned": stale}
