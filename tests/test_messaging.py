from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from faststream.rabbit import RabbitBroker
from pamqp.commands import Basic

from app.messaging import PublishFailed, publish_confirmed


async def test_retry_keeps_event_identity_but_uses_a_new_amqp_message_id():
    broker = AsyncMock(spec=RabbitBroker)
    broker.publish.side_effect = [TimeoutError(), Basic.Ack()]
    event_id = uuid4()
    payload = {"event_id": str(event_id)}

    with pytest.raises(PublishFailed, match="TimeoutError"):
        await publish_confirmed(
            broker, payload, event_id=event_id, routing_key="visits.completed.v1"
        )
    await publish_confirmed(broker, payload, event_id=event_id, routing_key="visits.completed.v1")

    first, second = broker.publish.await_args_list
    assert first.args == second.args == (payload,)
    assert first.kwargs["correlation_id"] == second.kwargs["correlation_id"] == str(event_id)
    assert first.kwargs["message_id"] != second.kwargs["message_id"]
    assert first.kwargs["mandatory"] and second.kwargs["mandatory"]
    assert first.kwargs["persist"] and second.kwargs["persist"]
