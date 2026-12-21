"""Phase 2.5 spike: Flink Agents ReAct job with a real Fluss lookup tool.

Bounded collection source so the spike finishes. Prints the ReAct output;
the TaskManager log must also show `[react-tool] lookup_camera`.
"""

from __future__ import annotations

import json
import os
import urllib.request

from pyflink.datastream import StreamExecutionEnvironment

from flink_agents.api.agents.react_agent import ReActAgent
from flink_agents.api.chat_message import ChatMessage, MessageRole
from flink_agents.api.core_options import AgentExecutionOptions
from flink_agents.api.execution_environment import AgentsExecutionEnvironment
from flink_agents.api.prompts.prompt import Prompt
from flink_agents.api.resource import ResourceDescriptor, ResourceName, ResourceType
from flink_agents.api.tools.tool import Tool

import fluss_tools


def _sample_camera_id() -> str:
    base = (os.environ.get("FLUSS_LOOKUP_URL") or "http://fluss-lookup:8088").rstrip("/")
    with urllib.request.urlopen(f"{base}/cameras", timeout=10) as response:
        payload = json.loads(response.read().decode())
    cameras = payload.get("cameras") or []
    if not cameras:
        raise RuntimeError("Fluss lookup returned no cameras")
    return str(cameras[0]["camera_id"])


def _chat_connection() -> ResourceDescriptor:
    key = (os.environ.get("MISTRAL_API_KEY") or "").strip()
    if key:
        base = (os.environ.get("MISTRAL_BASE_URL") or
                "https://api.mistral.cloudera-applied-ai.com").rstrip("/")
        if not base.endswith("/v1"):
            base = f"{base}/v1"
        return ResourceDescriptor(
            clazz=ResourceName.ChatModel.OPENAI_COMPLETIONS_CONNECTION,
            api_key=key,
            api_base_url=base,
            timeout=30.0,
        )
    stub = (os.environ.get("REACT_STUB_URL") or "http://react-stub:8090/v1").rstrip("/")
    return ResourceDescriptor(
        clazz=ResourceName.ChatModel.OPENAI_COMPLETIONS_CONNECTION,
        api_key="streamhouse-stub",
        api_base_url=stub,
        timeout=15.0,
    )


def _model_name() -> str:
    if (os.environ.get("MISTRAL_API_KEY") or "").strip():
        return "mistral-small-latest"
    return "streamhouse-react-stub"


SPIKE_PROMPT = Prompt.from_messages(
    messages=[
        ChatMessage.of(
            MessageRole.SYSTEM,
            "You are a city traffic-operations agent. Look up the camera in "
            "Fluss with lookup_camera before recommending. Reply with one "
            "concise recommended action.",
        ),
        ChatMessage.of(
            MessageRole.USER,
            "camera_id: {camera_id}",
        ),
    ],
)


def main() -> None:
    camera_id = os.environ.get("SPIKE_CAMERA_ID") or _sample_camera_id()
    print(f"[agents-spike] camera_id={camera_id}", flush=True)

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    agents_env = AgentsExecutionEnvironment.get_execution_environment(env)
    agents_env.get_config().set(AgentExecutionOptions.NUM_ASYNC_THREADS, 1)

    agents_env.add_resource(
        "mistral_connection",
        ResourceType.CHAT_MODEL_CONNECTION,
        _chat_connection(),
    ).add_resource(
        "lookup_camera",
        ResourceType.TOOL,
        Tool.from_callable(fluss_tools.lookup_camera),
    )

    react_agent = ReActAgent(
        chat_model=ResourceDescriptor(
            clazz=ResourceName.ChatModel.OPENAI_COMPLETIONS_SETUP,
            connection="mistral_connection",
            model=_model_name(),
            tools=["lookup_camera"],
        ),
        prompt=SPIKE_PROMPT,
    )

    # Agents requires PickledByteArrayTypeInfo. An explicit MAP type fails
    # compile; the default from_collection pickle path is the supported one.
    camera_stream = env.from_collection([{"camera_id": camera_id}]).map(lambda row: row)
    output = (
        agents_env.from_datastream(
            input=camera_stream, key_selector=lambda row: row["camera_id"]
        )
        .apply(react_agent)
        .to_datastream()
    )
    output.print()
    agents_env.execute("streamhouse-agents-spike")


if __name__ == "__main__":
    main()
