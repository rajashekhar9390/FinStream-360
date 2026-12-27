"""Optional synthetic Event Hubs producer. Requires azure-eventhub."""
import os
import sys
import time
from azure.eventhub import EventHubProducerClient, EventData

with EventHubProducerClient.from_connection_string(
    os.environ['EVENTHUB_SEND'], eventhub_name=os.getenv('HUB','payments')
) as producer, open(sys.argv[1], encoding='utf-8') as src:
    batch = producer.create_batch()
    for i, line in enumerate(src,1):
        batch.add(EventData(line.strip()))
        if i%100==0:
            producer.send_batch(batch)
            time.sleep(1)
            batch = producer.create_batch()
    if len(batch):
        producer.send_batch(batch)
