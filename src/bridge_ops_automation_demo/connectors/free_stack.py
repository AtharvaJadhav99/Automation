from __future__ import annotations

import json
import time
from dataclasses import dataclass

import requests


@dataclass
class RedmineClient:
    api_url: str
    api_key: str
    project_id: str
    tracker_id: str = "1"
    request_timeout: int = 60
    retries: int = 1
    retry_backoff_seconds: float = 1.5

    @property
    def enabled(self) -> bool:
        return bool(self.api_url and self.api_key and self.project_id)

    def create_item(self, item_name: str, column_values: dict[str, str]) -> dict:
        if not self.enabled:
            return {
                "mode": "mock",
                "message": "Redmine not configured",
                "item_name": item_name,
                "column_values": column_values,
            }

        endpoint = self.api_url.rstrip("/") + "/issues.json"
        payload = {
            "issue": {
                "project_id": self.project_id,
                "tracker_id": int(self.tracker_id),
                "subject": item_name,
                "description": json.dumps(column_values, default=str),
            }
        }
        headers = {
            "X-Redmine-API-Key": self.api_key,
            "Content-Type": "application/json",
        }

        attempts = max(1, int(self.retries) + 1)
        for attempt in range(attempts):
            try:
                resp = requests.post(
                    endpoint,
                    json=payload,
                    headers=headers,
                    timeout=self.request_timeout,
                )
                if resp.status_code >= 500 and attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                if not resp.ok:
                    return {"mode": "error", "status_code": resp.status_code, "payload": resp.text[:1000]}
                return {"mode": "live", "payload": resp.json() if resp.text else {"status_code": resp.status_code}}
            except (requests.Timeout, requests.ConnectionError) as exc:
                if attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                return {"mode": "error", "message": str(exc)}
            except requests.RequestException as exc:
                if attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                return {"mode": "error", "message": str(exc)}
            except Exception as exc:  # noqa: BLE001
                return {"mode": "error", "message": str(exc)}
        return {"mode": "error", "message": "Unknown Redmine connector error"}


@dataclass
class SuiteCRMClient:
    api_url: str
    access_token: str
    client_id: str = ""
    client_secret: str = ""
    username: str = ""
    password: str = ""
    token_url: str = ""
    _cached_access_token: str = ""
    _cached_access_token_expiry_epoch: float = 0.0
    request_timeout: int = 60
    retries: int = 1
    retry_backoff_seconds: float = 1.5

    @property
    def enabled(self) -> bool:
        has_static = bool(self.api_url and self.access_token)
        has_password_grant = bool(
            self.api_url and self.client_id and self.client_secret and self.username and self.password
        )
        return has_static or has_password_grant

    def _resolve_token_url(self) -> str:
        if self.token_url:
            return self.token_url.rstrip("/")
        return self.api_url.rstrip("/") + "/Api/access_token"

    def _get_access_token(self) -> tuple[str, dict | None]:
        if self.access_token:
            return self.access_token, None

        now = time.time()
        if self._cached_access_token and now < self._cached_access_token_expiry_epoch:
            return self._cached_access_token, None

        token_endpoint = self._resolve_token_url()
        attempts = max(1, int(self.retries) + 1)
        for attempt in range(attempts):
            try:
                resp = requests.post(
                    token_endpoint,
                    data={
                        "grant_type": "password",
                        "client_id": self.client_id,
                        "client_secret": self.client_secret,
                        "username": self.username,
                        "password": self.password,
                    },
                    headers={"Content-Type": "application/x-www-form-urlencoded"},
                    timeout=self.request_timeout,
                )
                if resp.status_code >= 500 and attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                if not resp.ok:
                    return "", {"mode": "error", "status_code": resp.status_code, "payload": resp.text[:1000]}

                payload = resp.json()
                token = str(payload.get("access_token", "")).strip()
                expires_in = int(payload.get("expires_in", 3600) or 3600)
                if not token:
                    return "", {"mode": "error", "message": "SuiteCRM token endpoint did not return access_token"}

                self._cached_access_token = token
                # Refresh a bit early to avoid edge expiry.
                self._cached_access_token_expiry_epoch = now + max(60, expires_in - 120)
                return token, None
            except (requests.Timeout, requests.ConnectionError) as exc:
                if attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                return "", {"mode": "error", "message": str(exc)}
            except requests.RequestException as exc:
                if attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                return "", {"mode": "error", "message": str(exc)}
            except Exception as exc:  # noqa: BLE001
                return "", {"mode": "error", "message": str(exc)}
        return "", {"mode": "error", "message": "Unknown SuiteCRM token retrieval error"}

    def create_ticket(self, subject: str, content: str, priority: str = "MEDIUM") -> dict:
        if not self.enabled:
            return {
                "mode": "mock",
                "message": "SuiteCRM not configured",
                "subject": subject,
                "priority": priority,
            }

        token, token_error = self._get_access_token()
        if token_error is not None:
            return token_error

        endpoint = self.api_url.rstrip("/") + "/Api/V8/module"
        payload = {
            "data": {
                "type": "Cases",
                "attributes": {
                    "name": subject,
                    "description": content,
                    "priority": priority,
                },
            }
        }

        attempts = max(1, int(self.retries) + 1)
        for attempt in range(attempts):
            try:
                resp = requests.post(
                    endpoint,
                    json=payload,
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                    },
                    timeout=self.request_timeout,
                )
                if resp.status_code >= 500 and attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                if not resp.ok:
                    return {"mode": "error", "status_code": resp.status_code, "payload": resp.text[:1000]}
                return {"mode": "live", "payload": resp.json()}
            except (requests.Timeout, requests.ConnectionError) as exc:
                if attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                return {"mode": "error", "message": str(exc)}
            except requests.RequestException as exc:
                if attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                return {"mode": "error", "message": str(exc)}
            except Exception as exc:  # noqa: BLE001
                return {"mode": "error", "message": str(exc)}
        return {"mode": "error", "message": "Unknown SuiteCRM connector error"}


@dataclass
class NodeRedEventClient:
    endpoint: str
    token: str = ""
    request_timeout: int = 30
    retries: int = 1
    retry_backoff_seconds: float = 1.0

    @property
    def enabled(self) -> bool:
        return bool(self.endpoint)

    def emit_event(self, event_type: str, payload: dict) -> dict:
        if not self.enabled:
            return {
                "mode": "mock",
                "message": "Node-RED webhook not configured",
                "event_type": event_type,
            }

        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"

        body = {
            "event_type": event_type,
            "payload": payload,
        }

        attempts = max(1, int(self.retries) + 1)
        for attempt in range(attempts):
            try:
                resp = requests.post(self.endpoint, json=body, headers=headers, timeout=self.request_timeout)
                if resp.status_code >= 500 and attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                if not resp.ok:
                    return {"mode": "error", "status_code": resp.status_code, "payload": resp.text[:1000]}
                content_type = resp.headers.get("content-type", "")
                if "application/json" in content_type.lower():
                    return {"mode": "live", "payload": resp.json()}
                return {"mode": "live", "payload": resp.text[:1000]}
            except (requests.Timeout, requests.ConnectionError) as exc:
                if attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                return {"mode": "error", "message": str(exc)}
            except requests.RequestException as exc:
                if attempt < attempts - 1:
                    time.sleep(self.retry_backoff_seconds)
                    continue
                return {"mode": "error", "message": str(exc)}
            except Exception as exc:  # noqa: BLE001
                return {"mode": "error", "message": str(exc)}
        return {"mode": "error", "message": "Unknown Node-RED connector error"}
