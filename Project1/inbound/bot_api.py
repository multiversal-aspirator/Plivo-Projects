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

#for Metrics
from pipecat.observers.loggers.metrics_log_observer import MetricsLogObserver

load_dotenv()



async def make_api_call(
    call_uuid: str,
    server_url: str,
):
    auth_id = os.environ["PLIVO_AUTH_ID"]
    auth_token = os.environ["PLIVO_AUTH_TOKEN"]

    plivo_client = plivo.RestClient(auth_id=auth_id,auth_token=auth_token)

    aleg_url = f"{server_url.rstrip('/')}/transfer/"

    response = await asyncio.to_thread(
        plivo_client.calls.transfer,
        legs="aleg",
        aleg_url=aleg_url,
        call_uuid=call_uuid,
    )
    
    return response





async def run_bot(transport: BaseTransport, 
        handle_sigint: bool,
        call_uuid: str = None,
        server_url: str = None,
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

        await asyncio.sleep(2.5) # jwait for the above to be spoken

        await make_api_call(call_uuid=call_uuid, server_url=server_url)

        await params.llm.push_frame(
            EndWorkerFrame(),
            FrameDirection.UPSTREAM,
        )


    
    llm = GoogleLLMService(
        api_key=os.getenv("GOOGLE_API_KEY"),
        model="gemini-3.5-flash-lite",  # or gemini-1.5-pro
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
                "If the user asks for a human, live agent, representative, or escalation, "
                "immediately call the handoff_to_human tool and do not try to handle it yourself."
            ),
        }
    ]

    context = LLMContext(messages=messages, tools=[handoff_to_human])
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

    await run_bot(transport, runner_args.handle_sigint, call_uuid=call_uuid,server_url=server_url)


if __name__ == "__main__":
    from pipecat.runner.run import main

    main()
