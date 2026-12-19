#
# Copyright (c) 2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""An example server for Plivo to start WebSocket streaming to Pipecat Cloud."""

import base64
import json
import os

import requests  # FIX: used to add the ai-agent through the REST API (see add_ai_agent_participant)
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, Request, WebSocket
from starlette.responses import Response

from plivo import plivoxml

import plivo
# Load environment variables from .env file
load_dotenv()

auth_id = os.environ["PLIVO_AUTH_ID"]
auth_token = os.environ["PLIVO_AUTH_TOKEN"]

plivo_client = plivo.RestClient(auth_id=auth_id,auth_token=auth_token)

app = FastAPI(title="Plivo XML Server", description="Serves XML for Plivo WebSocket streaming")


# FIX: the Python SDK's add_participant() has no ai_agent_stream_* arguments, so the
# ai-agent participant is added by calling Plivo's REST API directly.
def add_ai_agent_participant(mpc_name: str, from_number: str, to_number: str, ws_url: str):
    url = f"https://api.plivo.com/v1/Account/{auth_id}/MultiPartyCall/name_{mpc_name}/Participant/"
    payload = {
        "role": "ai-agent",
        "from": from_number,
        "to": to_number,
        "ai_agent_stream_service_url": ws_url,
        "ai_agent_stream_content_type": "audio/x-mulaw;rate=8000",
        "start_mpc_on_enter": True,
    }
    resp = requests.post(url, auth=(auth_id, auth_token), json=payload, timeout=10)
    if resp.status_code >= 400:
        print(f"Add ai-agent failed ({resp.status_code}): {resp.text}")
    resp.raise_for_status()
    return resp.json()


def get_websocket_url(host: str, body_data: dict = None):
    """Construct WebSocket URL based on environment variables with query parameters."""
    env = os.getenv("ENV", "local").lower()

    # Build query parameters
    query_params = []

    if env == "production":
        agent_name = os.getenv("AGENT_NAME")
        org_name = os.getenv("ORGANIZATION_NAME")

        if not agent_name or not org_name:
            raise ValueError(
                "AGENT_NAME and ORGANIZATION_NAME must be set in environment variables for production"
            )

        service_host = f"{agent_name}.{org_name}"
        query_params.append(f"serviceHost={service_host}")
        print("If deployed in a region other than us-west (default), update websocket url!")
        base_url = "wss://api.pipecat.daily.co/ws/plivo"
        # uncomment appropriate region url:
        # base_url = wss://us-east.api.pipecat.daily.co/ws/plivo
        # base_url = wss://eu-central.api.pipecat.daily.co/ws/plivo
        # base_url = wss://ap-south.api.pipecat.daily.co/ws/plivo
    else:
        base_url = f"wss://{host}/ws"

    # Add body data as query parameter
    if body_data:
        body_json = json.dumps(body_data)
        body_encoded = base64.b64encode(body_json.encode("utf-8")).decode("utf-8")
        query_params.append(f"body={body_encoded}")

    # Construct final URL
    if query_params:
        return f"{base_url}?{'&'.join(query_params)}"
    else:
        return base_url

@app.api_route("/hold-music/", methods=["GET", "POST"])
async def hold_music():
    xml = plivoxml.ResponseElement()
    xml.add(plivoxml.PlayElement("https://s3.amazonaws.com/plivocloud/music.mp3", loop=0)) #public music taken from docs
    return Response(content=xml.to_string(), media_type="application/xml")

@app.api_route("/answer/", methods=["GET", "POST"])
async def start_call(
    request: Request
):


    form_data = await request.form() if request.method == "POST" else {}
    params = {**request.query_params, **form_data}

    host = request.headers.get("host")

    if not host:
        raise HTTPException(status_code=400, detail="Unable to determine server host")


    from_number = params.get("From", "")
    to_number = params.get("To", "")

    xml = plivoxml.ResponseElement()
    xml.add(
        plivoxml.MultiPartyCallElement(
            content="friendly_name",
            role="customer",
            stay_alone=True,
            start_mpc_on_enter=True,
            end_mpc_on_exit=True,
            status_callback_url=f"https://{host}/event-listener/?from={from_number}&to={to_number}",
            status_callback_events="participant-state-changes",
            customer_hold_music_url=f"https://{host}/hold-music/",
            customer_hold_music_method="GET",
        )
    )
    return Response(content=xml.to_string(), media_type="application/xml")

@app.api_route("/event-listener/", methods=["GET", "POST"])
async def mpc_events(request: Request):

    form_data = await request.form() if request.method == "POST" else {}
    params = {**request.query_params, **form_data}

    event_name = params.get("EventName")
    mpc_name = params.get("MPCName")
    role = params.get("ParticipantRole")
    from_number = params.get("from")
    to_number = params.get("to")
    host = request.headers.get("host")

    if event_name == "ParticipantJoin" and role == "customer": #taken from xml documentation status callback events list
        body_data = {
            "mpc_name": mpc_name,
            "server_url": f"https://{host}",
            "from": from_number,
            "to": to_number,
        }
        ws_url = get_websocket_url(host, body_data)

        # FIX: was plivo_client.multi_party_calls.add_participant(..., to=..., ai_agent_stream_...=...)
        # which raised "TypeError: got an unexpected keyword argument 'to'"
        add_ai_agent_participant(mpc_name, to_number, to_number, ws_url)

    elif event_name == "ParticipantExit" and role == "agent":
        plivo_client.multi_party_calls.stop(friendly_name=mpc_name)

    return Response(status_code=200)


@app.websocket("/ws")
async def websocket_endpoint(
    websocket: WebSocket,
    body: str = Query(None),
    serviceHost: str = Query(None),
):
    """Handle WebSocket connections for inbound calls."""
    await websocket.accept()
    print("WebSocket connection accepted for inbound call")

    print(f"Received query params - body: {body}, serviceHost: {serviceHost}")

    # Decode body parameter if provided
    body_data = {}
    if body:
        try:
            # Base64 decode the JSON (it was base64-encoded in the webhook handler)
            decoded_json = base64.b64decode(body).decode("utf-8")
            body_data = json.loads(decoded_json)
            print(f"Decoded body data: {body_data}")
        except Exception as e:
            print(f"Error decoding body parameter: {e}")
    else:
        print("No body parameter received")

    try:
        # Import the bot function from the bot module
        from pipecat.runner.types import WebSocketRunnerArguments

        from bot_mpc import bot

        # Create runner arguments and run the bot
        runner_args = WebSocketRunnerArguments(websocket=websocket, body=body_data) # body data added for api request
        runner_args.handle_sigint = False

        # TODO: When WebSocketRunnerArguments supports body, add it here:
        # runner_args = WebSocketRunnerArguments(websocket=websocket, body=body_data)

        await bot(runner_args)

    except Exception as e:
        print(f"Error in WebSocket endpoint: {e}")
        await websocket.close()


if __name__ == "__main__":
    # Run the server on port 7860
    # Use with ngrok: ngrok http 7860
    uvicorn.run(app, host="0.0.0.0", port=7860)