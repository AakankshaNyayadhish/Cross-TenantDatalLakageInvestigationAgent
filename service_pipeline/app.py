import asyncio
import logging
from pathlib import Path
from typing import Literal
from uuid import uuid4

from fastapi import HTTPException
from fastapi.staticfiles import StaticFiles
from pydantic import ConfigDict

from iat_service.iat_app import IATApp
from iat_service.models import (
    IATAppRouters,
    IATRequest,
    IATResponse,
    IATRouterArgs,
    IATServiceConfig,
)
from iat_service.router import IATRouter

from agent_pipeline.run_agent import run_turn
from retrieval_pipeline.document_sections import DEMO_REQUEST_IDS


logger = logging.getLogger(__name__)


class ChatRequest(IATRequest):
    model_config = ConfigDict(populate_by_name=True, alias_generator=None)
    investigated_request_id: Literal[*DEMO_REQUEST_IDS]


class ChatResponse(IATResponse):
    model_config = ConfigDict(populate_by_name=True, alias_generator=None)
    status: Literal["COMPLETE"]
    request_id: str
    investigated_request_id: str
    answer: str
    finding: dict


class InvestigationService:
    def __init__(self):
        self.lock = asyncio.Lock()

    async def chat(self, request):
        async with self.lock:
            try:
                outcome = await run_turn(request.investigated_request_id)
            except TimeoutError as error:
                raise HTTPException(
                    status_code=504, detail="The investigation timed out."
                ) from error
            except Exception as error:
                logger.exception("Investigation failed.")
                raise HTTPException(
                    status_code=503,
                    detail="Investigation unavailable. Check the service terminal.",
                ) from error

        return ChatResponse(
            status="COMPLETE",
            request_id="req-" + uuid4().hex,
            investigated_request_id=request.investigated_request_id,
            **outcome,
        )


class ChatRouter(IATRouter):
    async def __call__(self, request: ChatRequest) -> ChatResponse:
        return await self.additional_kwargs["investigation_service"].chat(request)


service = InvestigationService()
config = IATServiceConfig(
    routers={
        "chat": IATAppRouters(
            label="chat",
            router_class=ChatRouter,
            router_args=IATRouterArgs(
                path="/chat",
                methods=["POST"],
                response_model=ChatResponse,
            ),
            additional_kwargs={"investigation_service": service},
        ),
    },
)

iat_application = IATApp(
    config=config,
    router_args=list(config.routers.values()),
    middlewares=[],
    shutdown_hooks={},
    health_checks_calls={},
)
app = iat_application.app
app.mount(
    "/ui",
    StaticFiles(
        directory=Path(__file__).resolve().parents[1] / "frontend",
        html=True,
    ),
    name="ui",
)
