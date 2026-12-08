import hashlib
import json


def compute_request_hash(
    user_id: str,
    channel: str,
    priority: str,
    template: str | None,
    payload: dict,
) -> str:
    data = {
        "user_id": user_id,
        "channel": channel,
        "priority": priority,
        "template": template,
        "payload": payload,
    }

    serialized = json.dumps(
        data,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )

    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()
