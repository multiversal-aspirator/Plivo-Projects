# Project 1

This project is a Pipecat-based chatbot that integrates with Plivo to handle WebSocket connections and provide real-time communication. The project includes FastAPI endpoints for starting a call and handling WebSocket connections along with hand off functionality to a human via 3 methods :- 
- Dial Element
- Transfer API
- MultiParty Call

## How It Works

When someone calls your Plivo number:

1. **Plivo calls your webhook**: `GET https://your-server.com/` with call info (From, To, CallUUID)
2. **Server returns XML**: Tells Plivo to start a WebSocket stream to your bot
3. **WebSocket connection**: Audio streams between caller and your bot
4. **Call information**: Phone numbers are passed via query parameters in the WebSocket URL to your bot
5. **Handoff Functionality**: If the caller asks to call a human then the AI agent can handoff the call to a human support executive.

## Prerequisites

### Plivo

- A Plivo account with:
  - API Key
  - A purchased phone number that supports voice calls

### AI Services

- Google API key for the LLM inference
- Deepgram API key for speech-to-text
- Plivo Account for text-to-speech via Koyal

### System

- Python 3.11+
- `uv` package manager
- ngrok 
- plivo Python SDK

## Setup

1. Set up a virtual environment and install dependencies:

   ```sh
   cd inbound
   uv sync
   ```

2. Create an .env file and add API keys:

   ```sh
   cp env.example .env
   ```

## Environment Configuration

The bot supports one deployment mode controlled by the `ENV` variable:

### Local Development (`ENV=local`)

- Uses your local server or ngrok URL for WebSocket connections
- Default configuration for development and testing
- WebSocket connections go directly to your running server

## Local Development

### Configure Plivo URLs

1. Start ngrok:
   In a new terminal, start ngrok to tunnel the local server:

   ```sh
   ngrok http 7860
   ```

   > Tip: Use the `--subdomain` flag for a reusable ngrok URL.

2. Update the Plivo Application:

   - Go to your Plivo console and navigate to Applications
   - Select "Create Application" or edit an existing one
   - Set the Primary Answer URL to your ngrok URL: `https://your-subdomain.ngrok.io/`
   - Ensure the Answer Method is set to GET (not POST)
   - Save the application
   - Configure your number to use the newly created (or updated) application:
     - Go to Phone Numbers > Purchased Numbers
     - Edit your Plivo number
     - Select Application Type: Application
     - In the Application form, select your application
     - Click "Save changes" to save

The bot automatically receives the caller's and called phone numbers for personalized responses via the body parameter.

### Run the Local Server

`server_dial.py` / `server_api.py`/`server_mpc.py` run a FastAPI server, which Plivo uses to coordinate the inbound call. Run the server using:

```bash
uv run server_[desired handoff method].py
```

### Call your Bot

Place a call to the number associated with your bot. The bot will answer and start the conversation.

When The human asks to talk to a human, the Agent will call an appropriate tool(s) to initiate a handoff.

