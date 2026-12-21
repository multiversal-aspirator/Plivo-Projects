#
# Copyright (c) 2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

import os
from asyncio.transports import BaseTransport

from dotenv import load_dotenv
from loguru import logger
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.runner.types import RunnerArguments
from pipecat.runner.utils import create_transport
from pipecat.services.plivo.tts import PlivoTTSService
from pipecat.services.deepgram.stt import DeepgramSTTService
from pipecat.services.google.llm import GoogleLLMService,GoogleThinkingConfig # from pipecat.services.google import GoogleLLMService is given wrong in Plivo's implementation on https://www.plivo.com/docs/voice-agents/audio-streaming/integration-guides/pipecat/gemini-cartesia
from pipecat.transports.base_transport import BaseTransport
from pipecat.transports.websocket.fastapi import FastAPIWebsocketParams
from pipecat.workers.runner import WorkerRunner

#Extra Frames to get the handoff working
from pipecat.services.llm_service import FunctionCallParams
from pipecat.frames.frames import EndWorkerFrame, TTSSpeakFrame
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.google.llm import GoogleLLMService
from pipecat.serializers.plivo import PlivoFrameSerializer

#Handle Barge-in
#from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.turns.user_start import MinWordsUserTurnStartStrategy
from pipecat.turns.user_turn_strategies import UserTurnStrategies

#for api
import plivo
import asyncio

#for mpc
from pipecat.frames.frames import FunctionCallResultProperties

#for Metrics
from pipecat.observers.loggers.metrics_log_observer import MetricsLogObserver

load_dotenv()

auth_id = os.environ["PLIVO_AUTH_ID"]
auth_token = os.environ["PLIVO_AUTH_TOKEN"]

plivo_client = plivo.RestClient(auth_id=auth_id,auth_token=auth_token)

def get_mid_from_role(mpc_name: str, target_role: str):
    response = plivo_client.multi_party_calls.list_participants(friendly_name=mpc_name)
    # FIX: the SDK returns objects, not dicts. Loop over the response directly and read
    # fields as attributes (participant.get() is an SDK API method, not dict access).
    for participant in response:
        if getattr(participant, "role", None) == target_role:
            return getattr(participant, "member_id", None)
    return None


async def run_bot(transport: BaseTransport,
        handle_sigint: bool,
        mpc_name: str = None,
        server_url: str = None,
        caller_id: str = None,
):

    async def handoff_to_human(params : FunctionCallParams):
        """
        Tool to be used when asked to be talked to a human
        Call this immediately when the user asks for a human, agent, or representative or for any escalation request.
        """
        await params.llm.push_frame(
            TTSSpeakFrame("Connecting you to a human agent now. Please hold."),
            FrameDirection.DOWNSTREAM,
        )

        await asyncio.sleep(5.0)

        def start_transfer():
            customer_mid = get_mid_from_role(mpc_name, "customer")
            if customer_mid:
                plivo_client.multi_party_calls.update_participant(
                    friendly_name=mpc_name,
                    participant_id=customer_mid,  # FIX: was member_id=
                    hold=True,
                )
            plivo_client.multi_party_calls.add_participant(
                friendly_name=mpc_name,
                role="agent",
                from_=caller_id,
                to_=os.environ["OTHER_NUMBER"],  # FIX: was to=
            )

        await asyncio.to_thread(start_transfer)


        await params.result_callback(
            {
                "status": "Customer is now on hold. The human agent is being dialed into the call.",
                "next_step": (
                    """Speak the summary out loud first. Call complete_transfer only after the agent has heard it and replied"""
                ),
            }, 
            properties=FunctionCallResultProperties(run_llm=False),  # wait for the human to speak
        )

    async def complete_transfer(params: FunctionCallParams, summary: str):
        """
        Call this as soon as the human agent speaks. It reads your summary to the agent,
        then takes the customer off hold and you leave the call.

        Args:
            summary: Two or three sentences for the human agent: who the customer is (if known),
                what they need, and anything already tried.
        """
        await params.llm.push_frame(TTSSpeakFrame(f"Hi, here is a quick summary. {summary}"), FrameDirection.DOWNSTREAM)
        await params.llm.push_frame(TTSSpeakFrame("Bringing the customer on the line now. Goodbye."), FrameDirection.DOWNSTREAM)
        await asyncio.sleep(len(summary.split()) / 2.5 + 5.0)

        def finish_transfer():
            customer_mid = get_mid_from_role(mpc_name, "customer")
            ai_mid = get_mid_from_role(mpc_name, "ai-agent")

            if customer_mid:
                plivo_client.multi_party_calls.update_participant(
                    friendly_name=mpc_name,
                    participant_id=customer_mid,  # FIX: was member_id=
                    hold=False,
                )
            if ai_mid:
                plivo_client.multi_party_calls.kick_participant(
                    friendly_name=mpc_name,
                    participant_id=ai_mid,  # FIX: was member_id=
                )

        await asyncio.to_thread(finish_transfer)

        await params.llm.push_frame(
            EndWorkerFrame(),
            FrameDirection.UPSTREAM,
        )


    llm = GoogleLLMService(
        api_key=os.getenv("GOOGLE_API_KEY"),
        model="gemini-3.5-flash-lite",  # or gemini-3.5-flash-lite use minimal thinking
        thinking=GoogleThinkingConfig(
            thinking_level="minimal",
            include_thoughts=False,
        )
    )

    stt = DeepgramSTTService(api_key=os.getenv("DEEPGRAM_API_KEY"))

    tts = PlivoTTSService(
        auth_id=os.environ["PLIVO_AUTH_ID"],
        auth_token=os.environ["PLIVO_AUTH_TOKEN"],
        settings=PlivoTTSService.Settings(
            voice="OmziUEKO4d83QuGMo3bP", #Voice Selected is Aman (English + Hindi)
        ),
    )

    messages = [
        {
            "role": "system",
            "content": (
                "You are a helpful voice assistant. "
                "1. Assist the customer with their inquiry. "
                "2. If the customer asks for a human agent or escalation, call 'handoff_to_human' tool. "
                "3. Once handoff_to_human is called, the customer is on hold. Wait for the human agent to speak, "
                "brief them concisely on what the customer needs, and then call 'complete_transfer' tool to connect them."
            ),
        }
    ]

    context = LLMContext(messages=messages, tools=[handoff_to_human, complete_transfer])
    '''user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context,
        user_params=LLMUserAggregatorParams(
            vad_analyzer=SileroVADAnalyzer(),
        ),
    )'''

    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context,
        user_params=LLMUserAggregatorParams(
            user_turn_strategies=UserTurnStrategies(
                start=[MinWordsUserTurnStartStrategy(min_words=3)],
            ),
            vad_analyzer=SileroVADAnalyzer(),
        ),
    )

    pipeline = Pipeline(
        [
            transport.input(),  # Websocket input from client
            stt,  # Speech-To-Text
            user_aggregator,
            llm,  # LLM
            tts,  # Text-To-Speech
            transport.output(),  # Websocket output to client
            assistant_aggregator,
        ]
    )

    worker = PipelineWorker(
        pipeline,
        params=PipelineParams(
            audio_in_sample_rate=8000,
            audio_out_sample_rate=8000,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
        observers=[MetricsLogObserver()]
    )

    runner = WorkerRunner(handle_sigint=handle_sigint)
    await runner.add_workers(worker)

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        # Kick off the conversation.
        context.add_message(
            {"role": "developer", "content": "Please introduce yourself to the user."}
        )
        await worker.queue_frames([LLMRunFrame()])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        await runner.cancel()

    await runner.run()


async def bot(runner_args: RunnerArguments):
    """Main bot entry point compatible with Pipecat Cloud."""

    body_data = getattr(runner_args,"body",None) or {}

    transport_params = {
        "plivo": lambda: FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
        ),
    }

    # create_transport auto-detects the telephony provider, builds the matching
    # serializer (here the PlivoFrameSerializer, using PLIVO_AUTH_ID / PLIVO_AUTH_TOKEN)
    # and sets add_wav_header=False, so the bot only supplies the params it cares about.
    transport = await create_transport(runner_args, transport_params)

    existing_serializer = transport._params.serializer
    if isinstance(existing_serializer, PlivoFrameSerializer):
        transport._params.serializer = PlivoFrameSerializer(
            stream_id=existing_serializer._stream_id,
            params=PlivoFrameSerializer.InputParams(auto_hang_up=False),
        )

    call_uuid = body_data.get("call_uuid")
    server_url = body_data.get("server_url")

    await run_bot(transport, runner_args.handle_sigint, mpc_name=body_data.get("mpc_name"),caller_id=body_data.get("to"))


if __name__ == "__main__":
    from pipecat.runner.run import main

    main()