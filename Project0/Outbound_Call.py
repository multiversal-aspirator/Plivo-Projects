import plivo
import os
from dotenv import load_dotenv

load_dotenv()

PLIVO_AUTH_ID = os.getenv('PLIVO_AUTH_ID')
PLIVO_AUTH_TOKEN = os.getenv('PLIVO_AUTH_TOKEN')

RENTED_NUMBER = os.getenv('RENTED_NUMBER')
MY_NUMBER = os.getenv('MY_NUMBER')

client = plivo.RestClient(PLIVO_AUTH_ID, PLIVO_AUTH_TOKEN)

response = client.calls.create(
    from_= RENTED_NUMBER,  # Your Plivo number
    to_= MY_NUMBER,    # Destination number
    answer_url='https://s3.amazonaws.com/static.plivo.com/answer.xml',
    answer_method='GET'
)
"""
Answer.xml
<Response>
    <Speak>
    Congratulations! You've made your first outbound call!
    </Speak>
</Response>
"""
print(response)