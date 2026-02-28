from __future__ import annotations

from dataclasses import dataclass

import requests


HUBSPOT_TICKET_ENDPOINT = "https://api.hubapi.com/crm/v3/objects/tickets"


@dataclass
class HubSpotClient:
    private_app_token: str
    pipeline_id: str = ""

    @property
    def enabled(self) -> bool:
        return bool(self.private_app_token)

    def create_ticket(self, subject: str, content: str, priority: str = "MEDIUM") -> dict:
        if not self.enabled:
            return {
                "mode": "mock",
                "message": "HubSpot token not configured",
                "subject": subject,
                "priority": priority,
            }

        properties = {
            "subject": subject,
            "content": content,
            "hs_ticket_priority": priority,
        }
        if self.pipeline_id:
            properties["hs_pipeline"] = self.pipeline_id

        resp = requests.post(
            HUBSPOT_TICKET_ENDPOINT,
            json={"properties": properties},
            headers={
                "Authorization": f"Bearer {self.private_app_token}",
                "Content-Type": "application/json",
            },
            timeout=30,
        )
        resp.raise_for_status()
        return {"mode": "live", "payload": resp.json()}
