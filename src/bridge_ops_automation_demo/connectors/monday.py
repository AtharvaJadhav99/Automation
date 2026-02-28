from __future__ import annotations

import json
from dataclasses import dataclass

import requests


MONDAY_ENDPOINT = "https://api.monday.com/v2"


@dataclass
class MondayClient:
    api_token: str
    board_id: str
    group_id: str = ""

    @property
    def enabled(self) -> bool:
        return bool(self.api_token and self.board_id)

    def create_item(self, item_name: str, column_values: dict[str, str]) -> dict:
        if not self.enabled:
            return {
                "mode": "mock",
                "message": "monday token/board not configured",
                "item_name": item_name,
                "column_values": column_values,
            }

        query = """
        mutation ($board_id: ID!, $group_id: String, $item_name: String!, $column_values: JSON!) {
          create_item(board_id: $board_id, group_id: $group_id, item_name: $item_name, column_values: $column_values) {
            id
          }
        }
        """
        variables = {
            "board_id": self.board_id,
            "group_id": self.group_id or None,
            "item_name": item_name,
            "column_values": json.dumps(column_values),
        }
        resp = requests.post(
            MONDAY_ENDPOINT,
            json={"query": query, "variables": variables},
            headers={"Authorization": self.api_token, "Content-Type": "application/json"},
            timeout=30,
        )
        resp.raise_for_status()
        payload = resp.json()
        if "errors" in payload:
            return {"mode": "error", "payload": payload}
        return {"mode": "live", "payload": payload}
