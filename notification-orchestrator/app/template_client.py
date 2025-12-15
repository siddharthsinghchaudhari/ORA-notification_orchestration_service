import httpx
from app.config import settings
from app.models import TemplateRequest, TemplateResponse
import logging

logger = logging.getLogger(__name__)

async def render_template(template_name: str, variables: dict, language: str):
    url = f"{settings.TEMPLATE_SERVICE_BASE}/api/v2/template/render"
    payload = {
        "template_name": template_name,
        "data": variables,
        "language": language
    }
    timeout = settings.TEMPLATE_TIMEOUT_SECONDS
    async with httpx.AsyncClient(timeout=timeout) as client:
        resp = await client.post(url, json=payload)
        resp.raise_for_status()
        data = resp.json()
        # Try to match TemplateResponse shape
        return TemplateResponse(**data) if data else TemplateResponse(body="")


