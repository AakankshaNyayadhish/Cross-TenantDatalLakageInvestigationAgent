import argparse
import asyncio
import json
import logging
from pathlib import Path
from uuid import uuid4

import yaml
from langchain_core.messages import AIMessage, HumanMessage

from iat_agent.interfaces.interfaces import ConfigCrate, InputCrate
from iat_agent.pipelines.pipeline import IATAgentPipeline

from agent_pipeline.helpdesk_session import InvestigationSession
from agent_pipeline.helpdesk_tools import InvestigationInput
from retrieval_pipeline.document_sections import DEMO_REQUEST_IDS


CONFIG_PATH = Path(__file__).with_name("agent_config.yaml")
TURN_TIMEOUT_SECONDS = 420


async def build_agent(session):
    with CONFIG_PATH.open("r", encoding="utf-8") as file:
        config = ConfigCrate(**yaml.safe_load(file))

    tool = config.lambdas["investigate_request"]
    tool.lambda_schema = InvestigationInput
    tool.config = session
    logging.getLogger("iat-agent").setLevel(logging.WARNING)
    return await IATAgentPipeline.instantiate(config)


async def run_turn(request_id):
    session = InvestigationSession(request_id=request_id)
    pipeline = await build_agent(session)
    message = HumanMessage(
        content=f"Investigate the recorded demo request {request_id}.",
        id=uuid4().hex,
    )
    result = await asyncio.wait_for(
        pipeline.lowcode_pipeline_async(
            pipeline_input=InputCrate(
                pipeline_placeholders={"messages": [message]}
            ),
            predefined_runtime_graph_label="investigation_graph",
            framework_config={"recursion_limit": 8},
        ),
        timeout=TURN_TIMEOUT_SECONDS,
    )

    if session.finding is None:
        raise RuntimeError("The model did not call the investigation tool.")

    answer = next((
        item.content.strip()
        for item in reversed(result.output["messages"])
        if isinstance(item, AIMessage)
        and not item.tool_calls
        and isinstance(item.content, str)
        and item.content.strip()
    ), None)
    return {
        "finding": session.finding,
        "answer": answer or session.finding["summary"],
    }


async def main():
    parser = argparse.ArgumentParser(description="Run the Oracle IAT investigation agent.")
    parser.add_argument("request_id", choices=DEMO_REQUEST_IDS)
    args = parser.parse_args()
    result = await run_turn(args.request_id)
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
