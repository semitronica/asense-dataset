"""Read-only DynamoDB helpers for the ASENSE00000005 export.

Only Query on one device id is used. Numbers are parsed straight to int/float
because some stored values have more than 38 digits, which boto3's Decimal
deserializer rejects.
"""
import boto3

DEVICE = "ASENSE00000005"
PROFILE = "asense-iot"
REGION = "eu-central-1"
PAGE_LIMIT = 100


def client():
    return boto3.Session(profile_name=PROFILE, region_name=REGION).client("dynamodb")


def _num(s):
    try:
        return int(s)
    except ValueError:
        return float(s)


def decode(av):
    """Turn one DynamoDB AttributeValue into a plain Python value."""
    (t, v), = av.items()
    if t == "N":
        return _num(v)
    if t == "S":
        return v
    if t == "BOOL":
        return v
    if t == "NULL":
        return None
    if t == "L":
        return [decode(x) for x in v]
    if t == "M":
        return {k: decode(x) for k, x in v.items()}
    if t == "NS":
        return [_num(x) for x in v]
    if t == "SS":
        return list(v)
    if t == "B":
        return bytes(v)
    raise ValueError(f"unknown DynamoDB type {t}")


def query_page(c, table, t_from, t_to, ascending=True, start_key=None):
    """One Query page on id = DEVICE AND time BETWEEN t_from AND t_to."""
    params = dict(
        TableName=f"asense_table_{table}",
        KeyConditionExpression="#i = :id AND #t BETWEEN :a AND :b",
        ExpressionAttributeNames={"#i": "id", "#t": "time"},
        ExpressionAttributeValues={":id": {"S": DEVICE}, ":a": {"N": str(t_from)}, ":b": {"N": str(t_to)}},
        Limit=PAGE_LIMIT,
        ScanIndexForward=ascending,
        ReturnConsumedCapacity="TOTAL",
    )
    if start_key:
        params["ExclusiveStartKey"] = start_key
    r = c.query(**params)
    items = [{k: decode(v) for k, v in it.items()} for it in r["Items"]]
    return items, r.get("LastEvaluatedKey"), r["ConsumedCapacity"]["CapacityUnits"]
