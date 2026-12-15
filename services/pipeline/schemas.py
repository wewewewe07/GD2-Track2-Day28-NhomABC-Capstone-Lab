import pyarrow as pa


def fields(*pairs):
    return pa.schema(pairs)


STR, INT = pa.string(), pa.int64()
SCHEMAS = {
    "bronze/cdc": fields(
        ("topic", STR),
        ("partition_id", INT),
        ("offset_id", INT),
        ("key_id", STR),
        ("op", STR),
        ("after_json", STR),
        ("source_ms", INT),
    ),
    "bronze/documents": fields(
        ("revision", STR), ("sequence", INT), ("content_json", STR)
    ),
    "silver/accounts": fields(
        ("id", STR),
        ("display_name", STR),
        ("region", STR),
        ("segment", STR),
        ("status", STR),
        ("credit_vnd", INT),
        ("updated_at", STR),
    ),
    "silver/orders": fields(
        ("id", STR),
        ("account_id", STR),
        ("amount_vnd", INT),
        ("status", STR),
        ("updated_at", STR),
    ),
    "silver/credit_requests": fields(
        ("id", STR),
        ("account_id", STR),
        ("requested_vnd", INT),
        ("reason", STR),
        ("status", STR),
        ("idempotency_key", STR),
        ("updated_at", STR),
    ),
    "silver/documents": fields(
        ("id", STR),
        ("title", STR),
        ("category", STR),
        ("min_role", STR),
        ("content", STR),
    ),
    "gold/account_facts": fields(
        ("account_id", STR),
        ("display_name", STR),
        ("region", STR),
        ("segment", STR),
        ("status", STR),
        ("credit_vnd", INT),
        ("confirmed_order_count", INT),
        ("confirmed_total_vnd", INT),
        ("open_request_count", INT),
    ),
    "gold/region_summary": fields(
        ("region", STR),
        ("account_count", INT),
        ("credit_total_vnd", INT),
        ("confirmed_order_count", INT),
        ("confirmed_total_vnd", INT),
        ("open_request_count", INT),
    ),
}
TOPICS = {
    "vin.crm.accounts": "accounts",
    "vin.erp.orders": "orders",
    "vin.erp.credit_requests": "credit_requests",
}
