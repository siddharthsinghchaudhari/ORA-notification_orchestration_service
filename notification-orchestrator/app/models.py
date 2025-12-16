# Try to use the Model Main package provided by your project; fallback if not installed.
try:
    # adapt import to your actual package path
    from model_main.models import NotificationRequest, NotificationResponse, TemplateRequest, TemplateResponse
except Exception:
    from pydantic import BaseModel
    from typing import Dict, List, Optional

    class TemplateRequest(BaseModel):
        template_name: str
        variables: Dict[str, object]
        language: Optional[str] = None

    class TemplateResponse(BaseModel):
        subject: Optional[str]
        body: str

    class NotificationChannelRequest(BaseModel):
        recipient: str
        template_name: str
        variables: Dict[str, object] = {}
        metadata: Dict[str, object] = {}

    class NotificationRequest(BaseModel):
        event_code: str
        language: Optional[str] = None
        channels: Dict[str, NotificationChannelRequest]  # key: channel name e.g. "sms"
        # other common fields...

    class ChannelStatus(BaseModel):
        channel: str
        topic: str
        enqueued: bool
        error: Optional[str] = None

    class NotificationResponse(BaseModel):
        correlation_id: str
        event_code: str
        statuses: List[ChannelStatus]

    class APIResponse(BaseModel):
        status: int  # 0 = success, 1 = failure
        error: Optional[str] = None

