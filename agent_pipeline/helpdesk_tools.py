import asyncio
import json

from pydantic import BaseModel

from iat_agent.lambdas.lambda_type import LambdaFunction

from agent_pipeline.helpdesk_session import InvestigationSession
from retrieval_pipeline.helpdesk_retrieval import investigate_request


class InvestigationInput(BaseModel):
    """The request ID is provided by the current investigation session."""


class InvestigateRequest(LambdaFunction):
    def __call__(self) -> str:
        if not isinstance(self.config, InvestigationSession):
            raise RuntimeError("The tool has no investigation session.")

        if self.config.finding is None:
            self.config.finding = asyncio.run(
                investigate_request(self.config.request_id)
            )
        return json.dumps(
            self.config.finding, ensure_ascii=False, separators=(",", ":")
        )
