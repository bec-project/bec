import gc
import queue
import threading
from typing import Generator
from unittest import mock

import pytest
import redis
from redis.client import Pipeline

from bec_lib import messages
from bec_lib.endpoints import EndpointInfo, EndpointType, MessageEndpoints, MessageOp
from bec_lib.messages import ProcedureExecutionMessage
from bec_lib.redis_connector import (
    IncompatibleMessageForEndpoint,
    IncompatibleRedisOperation,
    MessageObject,
)
from bec_lib.redis_connector.managed_redis_connection import ManagedRedisConnection
from bec_lib.serialization import MsgpackSerialization
from bec_lib.tests.fixtures import FAKE_REDIS_POLL_MS, fake_redis_server

from .test_managed_redis_connection import TestMessage

# pylint: disable=protected-access
# pylint: disable=missing-function-docstring
# pylint: disable=missing-class-docstring
# pylint: disable=redefined-outer-name
# pylint: disable=unused-argument


TestStreamEndpoint = EndpointInfo("test", TestMessage, MessageOp.STREAM)
TestStreamEndpoint2 = EndpointInfo("test2", TestMessage, MessageOp.STREAM)


@pytest.fixture
def connected_connector(monkeypatch):
    monkeypatch.setattr(messages, "TestMessage", TestMessage, raising=False)
    connector = ManagedRedisConnection("localhost:1", redis_cls=fake_redis_server)
    monkeypatch.setattr(connector, "RETRY_ON_TIMEOUT", 0)
    connector.LISTENER_POLL_MS = FAKE_REDIS_POLL_MS
    try:
        connector.flushall()
        yield connector
    finally:
        connector.shutdown()


@pytest.mark.parametrize(
    "topics, threaded", [["topics", True], ["topics", False], [None, True], [None, False]]
)
def test_redis_connector_register_threaded(connected_connector, threaded, topics):
    connector = connected_connector
    if topics is None:
        with pytest.raises(ValueError):
            ret = connector.register(
                topics=topics, cb=lambda *args, **kwargs: ..., start_thread=threaded
            )
        return
    ret = connector.register(topics=topics, cb=lambda *args, **kwargs: ..., start_thread=threaded)
    if threaded:
        assert connector._events_listener_thread is not None


@pytest.mark.parametrize(
    "subscribed_topics, subscribed_patterns, msgs",
    [
        ["topics1", None, ["topics1"]],
        [["topics1", "topics2"], None, ["topics1", "topics2"]],
        [None, "pattern1", ["pattern1"]],
        [None, ["patt*", "top*"], ["pattern1", "topics1"]],
    ],
)
def test_redis_connector_register(
    connected_connector, subscribed_topics, subscribed_patterns, msgs
):
    connector = connected_connector
    test_msg = TestMessage()
    cb_mock = mock.Mock(spec=[])  # spec is here to remove all attributes
    if subscribed_topics:
        connector.register(
            subscribed_topics, subscribed_patterns, cb=cb_mock, start_thread=False, a=1
        )
        for msg in msgs:
            connector.send(msg, TestMessage())
            connector.poll_messages()
            msg_object = MessageObject(msg, TestMessage())
            cb_mock.assert_called_with(msg_object, a=1)
    if subscribed_patterns:
        connector.register(
            subscribed_topics, subscribed_patterns, cb=cb_mock, start_thread=False, a=1
        )
        for msg in msgs:
            connector.send(msg, TestMessage())
            connector.poll_messages()
            msg_object = MessageObject(msg, TestMessage())
            cb_mock.assert_called_with(msg_object, a=1)


def test_redis_connector_unregister(connected_connector):
    connector = connected_connector
    redisdb = connector._redis_conn

    on_msg_received = mock.Mock()
    received_event = mock.Mock(
        spec=[], side_effect=lambda msg_obj: on_msg_received(msg_obj.value.msg)
    )

    connector.register(topics=["topic1", "topic2"], cb=received_event, start_thread=False)

    connector.send("topic1", TestMessage(msg="topic1"))
    connector.poll_messages(timeout=1)
    on_msg_received.assert_called_once_with("topic1")
    connector.send("topic2", TestMessage(msg="topic2"))
    connector.poll_messages(timeout=1)
    on_msg_received.assert_called_with("topic2")

    connector.unregister("topic1", cb=received_event)

    on_msg_received.reset_mock()
    connector.send("topic1", TestMessage(msg="topic1"))
    connector.send("topic2", TestMessage(msg="topic2"))
    connector.poll_messages(timeout=1)
    on_msg_received.assert_called_once_with("topic2")

    on_msg_received.reset_mock()
    connector.unregister("topic2", cb=received_event)
    connector.send("topic1", TestMessage(msg="topic1"))
    connector.send("topic2", TestMessage(msg="topic2"))
    assert on_msg_received.call_count == 0
    assert redisdb.execute_command("PUBSUB CHANNELS") == []
    assert len(connector._topics_cb) == 0

    connector.register(patterns=["topic*"], cb=received_event, start_thread=False)

    connector.send("topic1", TestMessage(msg="topic1"))
    connector.poll_messages(timeout=1)
    on_msg_received.assert_called_once_with("topic1")
    connector.send("topic2", TestMessage(msg="topic2"))
    connector.poll_messages(timeout=1)
    on_msg_received.assert_called_with("topic2")
    connector.unregister(patterns=["topic*"])
    assert redisdb.execute_command("PUBSUB CHANNELS") == []
    assert len(connector._topics_cb) == 0


def test_redis_connector_unregister_all_for_callback(connected_connector):
    connector = connected_connector
    cb_mock = mock.Mock(spec=[])

    connector.register(topics=["topic1"], cb=cb_mock, start_thread=False)
    connector.register(patterns=["topic2:*"], cb=cb_mock, start_thread=False)
    connector.register(TestStreamEndpoint, cb=cb_mock, start_thread=False)

    connector.send("topic1", TestMessage(msg="topic1"))
    connector.poll_messages(timeout=1)
    connector.send("topic2:a", TestMessage(msg="topic2"))
    connector.poll_messages(timeout=1)
    connector.xadd("test", {"data": 1})
    connector.poll_messages(timeout=1)
    assert cb_mock.call_count == 3

    cb_mock.reset_mock()
    connector.unregister(cb=cb_mock)

    connector.send("topic1", TestMessage(msg="topic1"))
    connector.send("topic2:a", TestMessage(msg="topic2"))
    connector.xadd("test", {"data": 2})
    with pytest.raises(TimeoutError):
        connector.poll_messages(timeout=1)
    assert cb_mock.call_count == 0
    assert len(connector._topics_cb) == 0
    assert connector._stream_subs.all_topics == []


def test_redis_connector_register_identical(connected_connector):
    connector = connected_connector

    received_event1 = mock.Mock(spec=[])
    received_event2 = mock.Mock(spec=[])

    connector.register(topics="topic1", cb=received_event1, start_thread=False)
    connector.register(topics="topic1", cb=received_event1, start_thread=False)
    connector.register(topics="topic1", cb=received_event2, start_thread=False)
    connector.register(topics="topic2", cb=received_event1, start_thread=False)

    connector.send("topic1", TestMessage())
    connector.poll_messages(timeout=1)
    assert received_event1.call_count == 1
    assert received_event2.call_count == 1
    connector.send("topic2", TestMessage())
    connector.poll_messages(timeout=1)
    assert received_event1.call_count == 2


def test_redis_connector_unregister_cb_not_topic(connected_connector):
    connector = connected_connector

    topic1 = EndpointInfo("topic1", TestMessage, MessageOp.SEND)
    topic2 = EndpointInfo("topic2", TestMessage, MessageOp.SEND)

    received_event1 = mock.Mock(spec=[])
    received_event2 = mock.Mock(spec=[])

    connector.register(topics=topic1, cb=received_event1, start_thread=False)
    connector.register(topics=topic1, cb=received_event2, start_thread=False)
    connector.register(topics=topic2, cb=received_event1, start_thread=False)

    # normal behavior with two callbacks for the same topic
    connector.send(topic1.endpoint, TestMessage())
    connector.poll_messages(timeout=1)
    assert received_event1.call_count == 1
    assert received_event2.call_count == 1

    # unregistering one callback for a topic should not remove the topic from the list
    connector.unregister(topic1, cb=received_event1)
    connector.send(topic1.endpoint, TestMessage())
    connector.poll_messages(timeout=1)
    assert received_event1.call_count == 1
    assert received_event2.call_count == 2

    # unregistering the last callback for a topic should remove the topic from the list
    connector.unregister(topic1, cb=received_event2)
    connector.send(topic1.endpoint, TestMessage())
    try:
        connector.poll_messages(timeout=1)
    except TimeoutError:
        pass
    assert received_event1.call_count == 1
    assert received_event2.call_count == 2


def test_redis_connector_unregister_topic_keeps_others_alive(connected_connector):
    def send_msgs_and_poll():
        connector.send(topic1.endpoint, TestMessage())
        connector.send(topic2.endpoint, TestMessage())
        connector.poll_messages(timeout=1)

    connector = connected_connector

    topic1 = EndpointInfo("topic1", TestMessage, MessageOp.SEND)
    topic2 = EndpointInfo("topic2", TestMessage, MessageOp.SEND)

    received_event1 = mock.Mock(spec=[])
    received_event2 = mock.Mock(spec=[])

    connector.register(topics=topic1, cb=received_event1, start_thread=False)
    connector.register(topics=topic2, cb=received_event2, start_thread=False)

    # normal behavior with two callbacks for the two topics
    send_msgs_and_poll()
    assert received_event1.call_count == 1
    assert received_event2.call_count == 1

    # unregistering one callback/topic should leave the other topic alive
    connector.unregister(topic1, cb=received_event1)
    send_msgs_and_poll()
    assert received_event1.call_count == 1
    assert received_event2.call_count == 2

    # unregistering the last callback for a topic should remove the topic from the list
    connector.unregister(topic2, cb=received_event2)
    with pytest.raises(TimeoutError):
        send_msgs_and_poll()
    assert received_event1.call_count == 1
    assert received_event2.call_count == 2

    # adding a new callback for the topic should make it work again
    connector.register(topics=topic1, cb=received_event1, start_thread=False)
    send_msgs_and_poll()
    assert received_event1.call_count == 2
    assert received_event2.call_count == 2


def test_redis_register_poll_messages(connected_connector):
    connector = connected_connector
    cb_fcn_has_been_called = False

    def cb_fcn(msg, **kwargs):
        nonlocal cb_fcn_has_been_called
        cb_fcn_has_been_called = True
        assert kwargs["a"] == 1

    test_msg = TestMessage()
    connector.register("test", cb=cb_fcn, a=1, start_thread=False)
    connector._redis_conn.publish("test", MsgpackSerialization.dumps(test_msg))

    connector.poll_messages(timeout=1)

    assert cb_fcn_has_been_called

    with pytest.raises(TimeoutError):
        connector.poll_messages(timeout=0.1)


@pytest.mark.parametrize(
    "pipeline, raise_exception",
    [(None, True), (5, True), ({"a": 1}, True), (mock.MagicMock(spec=Pipeline), False)],
)
def test_redis_connector_execute_pipeline(connected_connector, pipeline, raise_exception):
    connector = connected_connector
    if raise_exception:
        with pytest.raises(TypeError):
            connector.execute_pipeline(pipeline)
    else:
        connector.execute_pipeline(pipeline)
        assert pipeline.execute.call_count == 1


def test_redis_connector_execute_pipeline_returns_list(connected_connector):
    connector = connected_connector
    pipe = connector.pipeline()
    connector.lpush(
        "test", messages.ScanMessage(point_id=5, scan_id="1234", data={"a": 1}), pipe=pipe
    )

    res = connector.execute_pipeline(pipe)
    assert isinstance(res, list) and len(res) == 1

    pipe = connector.pipeline()
    connector.lpush(
        "test", messages.ScanMessage(point_id=5, scan_id="1234", data={"a": 1}), pipe=pipe
    )
    connector.lpush(
        "test", messages.ScanMessage(point_id=5, scan_id="1234", data={"a": 1}), pipe=pipe
    )

    res = connector.execute_pipeline(pipe)
    assert isinstance(res, list) and len(res) == 2


def test_redis_connector_lpush(connected_connector):
    connector = connected_connector
    connector.lpush("test", "test_msg")
    assert connector._redis_conn.lrange("test", 0, -1) == [b"test_msg"]


def test_redis_connector_rpush(connected_connector):
    connector = connected_connector
    connector.rpush("test", "test_msg")
    assert connector._redis_conn.lrange("test", 0, -1) == [b"test_msg"]


def test_redis_connector_rpush_with_max_size_and_expire(connected_connector):
    connector = connected_connector
    connector.rpush("test", "test_msg1", max_size=2, expire=100)
    connector.rpush("test", "test_msg2", max_size=2, expire=100)
    connector.rpush("test", "test_msg3", max_size=2, expire=100)
    assert connector._redis_conn.lrange("test", 0, -1) == [b"test_msg2", b"test_msg3"]
    assert 0 < connector._redis_conn.ttl("test") <= 100


def test_redis_connector_lset(connected_connector):
    connector = connected_connector
    connector.lpush("test", "test_msg")
    connector.lset("test", 0, "test_msg2")
    assert connector._redis_conn.lrange("test", 0, -1) == [b"test_msg2"]


def test_redis_connector_lset_index_out_of_range(connected_connector):
    connector = connected_connector
    connector.lpush("test", "test_msg")
    with pytest.raises(redis.exceptions.ResponseError):
        connector.lset("test", 1, "test_msg2")


def test_redis_connector_xadd(connected_connector):
    connector = connected_connector
    connector.xadd("test", {"a": 1})
    assert connector._redis_conn.xrange("test", "-", "+")[0][1] == {
        b"a": MsgpackSerialization.dumps(1)
    }

    assert connector.xread("test", count=1) == [{"a": 1}]

    assert connector.xread("test2", count=1) is None
    connector.xadd("test2", {"a": 2})
    assert connector.xread("test2", count=1) == [{"a": 2}]


def test_redis_connector_xread_repeated(connected_connector):
    connector = connected_connector
    connector.xadd("test", {"a": 1})
    connector.xadd("test", {"a": 2})
    connector.xadd("test", {"a": 3})
    assert connector.xread("test", count=2, from_start=True) == [{"a": 1}, {"a": 2}]
    assert connector.xread("test", count=2) == [{"a": 3}]
    assert connector.xread("test", count=2) is None


def test_redis_connector_xrange(connected_connector):
    connector = connected_connector
    connector.xadd("test", {"a": 1})
    connector.xadd("test", {"a": 2})
    connector.xadd("test", {"a": 3})
    assert connector.xrange("test", "-", "+", count=2) == [{"a": 1}, {"a": 2}]
    assert connector.xrange("test", "-", "+") == [{"a": 1}, {"a": 2}, {"a": 3}]

    assert connector.xrange("test2", "-", "+") is None


@pytest.mark.timeout(5)
def test_redis_connector_register_stream(connected_connector):
    connector = connected_connector
    cb_mock1 = mock.Mock(spec=[])  # spec is here to remove all attributes
    cb_mock2 = mock.Mock(spec=[])  # spec is here to remove all attributes
    connector.register(TestStreamEndpoint, cb=cb_mock1, start_thread=False, a=1)
    connector.register(TestStreamEndpoint, cb=cb_mock2, start_thread=False, a=2)
    connector.xadd("test", {"data": 1})
    connector.poll_messages()
    cb_mock1.assert_called_once_with({"data": 1}, a=1)
    cb_mock2.assert_called_once_with({"data": 1}, a=2)
    cb_mock1.reset_mock()
    cb_mock2.reset_mock()
    connector.unregister("test", cb=cb_mock1)
    connector.xadd("test", {"data": 2})
    connector.poll_messages()
    cb_mock1.assert_not_called()
    cb_mock2.assert_called_once_with({"data": 2}, a=2)
    assert "test" in connector._stream_subs.all_topics
    connector.unregister("test")
    assert connector._stream_subs.all_topics == []


@pytest.mark.timeout(5)
def test_redis_connector_stream_cb_swapped_during_blocking_read(connected_connector):
    """Callbacks (un)registered while the listener is blocked in xread must (not) receive the
    messages that read returns."""
    connector = connected_connector
    cb_mock1 = mock.Mock(spec=[])
    cb_mock2 = mock.Mock(spec=[])
    in_read = threading.Event()
    proceed = threading.Event()
    orig_read = connector._try_read_streams

    def blocking_read(topics_ids, from_start=False):
        if not from_start:
            in_read.set()
            proceed.wait()
        return orig_read(topics_ids, from_start)

    with mock.patch.object(connector, "_try_read_streams", blocking_read):
        try:
            connector.register(TestStreamEndpoint, cb=cb_mock1, start_thread=False)
            assert in_read.wait(timeout=2)
            connector.unregister("test", cb=cb_mock1)
            connector.register(TestStreamEndpoint, cb=cb_mock2, start_thread=False)
            connector.xadd("test", {"data": 1})
        finally:
            proceed.set()
        # raises TimeoutError if the message was dropped instead of delivered to cb_mock2
        connector.poll_messages(timeout=2)
    cb_mock1.assert_not_called()
    cb_mock2.assert_called_once_with({"data": 1})


@pytest.mark.timeout(10)
def test_redis_connector_register_stream_identical(connected_connector):
    connector = connected_connector

    received_event1 = mock.Mock(spec=[])
    received_event2 = mock.Mock(spec=[])

    connector.register(TestStreamEndpoint, cb=received_event1, start_thread=False)
    connector.register(TestStreamEndpoint, cb=received_event2, start_thread=False)
    connector.register(TestStreamEndpoint2, cb=received_event1, start_thread=False)
    connector.register(TestStreamEndpoint2, cb=received_event2, start_thread=False)
    connector.xadd("test", {"data": 1})
    connector.poll_messages(timeout=1)
    assert received_event1.call_count == 1
    assert received_event2.call_count == 1
    connector.xadd("test2", {"data": 1})
    connector.poll_messages(timeout=1)
    assert received_event1.call_count == 2

    try:
        with pytest.raises(ValueError):
            connector.register(
                TestStreamEndpoint2, cb=received_event1, newest_only=True, start_thread=False
            )
        with pytest.raises(ValueError):
            connector.register(TestStreamEndpoint2, cb=received_event2, start_thread=False)
    finally:
        connector.unregister(TestStreamEndpoint2)


@pytest.mark.timeout(5)
@pytest.mark.parametrize(
    "endpoint",
    [
        [TestStreamEndpoint],
        [MessageEndpoints.processed_data("test"), MessageEndpoints.processed_data("test2")],
    ],
)
def test_redis_connector_register_stream_list(connected_connector, endpoint):
    connector = connected_connector
    cb_mock = mock.Mock(spec=[])  # spec is here to remove all attributes
    connector.register(endpoint, cb=cb_mock, start_thread=False, a=1)
    for ep in endpoint:
        connector.xadd(ep.endpoint, {"data": 1})
        connector.poll_messages()
    assert mock.call({"data": 1}, a=1) in cb_mock.mock_calls

    for ep in endpoint:
        connector.xadd(ep.endpoint, {"data": 2})
        connector.poll_messages()
    assert mock.call({"data": 2}, a=1) in cb_mock.mock_calls
    connector.unregister(endpoint)
    all_topics = connector._stream_subs.all_topics
    assert len(all_topics) == 0


@pytest.mark.timeout(10)
def test_redis_connector_register_stream_from_start(connected_connector):
    connector = connected_connector
    cb_mock1 = mock.Mock(spec=[])  # spec is here to remove all attributes
    cb_mock2 = mock.Mock(spec=[])  # spec is here to remove all attributes
    connector.xadd("test", {"data": 1})
    connector.xadd("test", {"data": 2})
    connector.register(TestStreamEndpoint, cb=cb_mock1, from_start=True, start_thread=False, a=1)
    connector.register(TestStreamEndpoint, cb=cb_mock2, start_thread=False, a=2)
    connector.poll_messages(timeout=1)
    cb_mock1.assert_has_calls([mock.call({"data": 1}, a=1), mock.call({"data": 2}, a=1)])
    cb_mock1.reset_mock()
    assert cb_mock2.call_count == 0
    connector.xadd("test", {"data": 3})
    connector.poll_messages(timeout=1)
    cb_mock1.assert_called_once_with({"data": 3}, a=1)
    cb_mock2.assert_called_once_with({"data": 3}, a=2)
    cb_mock1.reset_mock()
    connector.unregister(TestStreamEndpoint, cb=cb_mock1)
    connector.register(TestStreamEndpoint, cb=cb_mock1, from_start=True, start_thread=False, a=3)
    connector.poll_messages(timeout=1)
    cb_mock1.assert_has_calls(
        [mock.call({"data": 1}, a=3), mock.call({"data": 2}, a=3), mock.call({"data": 3}, a=3)]
    )
    cb_mock1.reset_mock()
    connector.unregister(TestStreamEndpoint, cb=cb_mock1)
    connector.register(TestStreamEndpoint, cb=cb_mock1, start_thread=False, a=4)
    with pytest.raises(TimeoutError):
        connector.poll_messages(timeout=1)
    cb_mock1.assert_not_called()


@pytest.mark.timeout(5)
def test_redis_connector_register_stream_newest_only(connected_connector):
    connector = connected_connector
    endpoint = TestStreamEndpoint
    received = queue.Queue()
    burst_published = threading.Event()
    read = connector._redis_conn.xrevrange

    def read_after_burst(topic, max_id, min_id, count):
        if min_id != "-":
            burst_published.wait()
        return read(topic, max_id, min_id, count)

    def callback(message):
        received.put(message)

    # Gate the reader itself. Callbacks run on a separate dispatcher thread.
    with mock.patch.object(connector._redis_conn, "xrevrange", side_effect=read_after_burst):
        try:
            connector.register(endpoint, cb=callback, newest_only=True)
            listener = next(
                iter(connector._stream_subs._direct_read_subs[endpoint.endpoint])
            ).thread
            connector.xadd(endpoint.endpoint, {"data": 0})
            assert received.get(timeout=2) == {"data": 0}

            for value in range(1, 4):
                connector.xadd(endpoint.endpoint, {"data": value})
        finally:
            burst_published.set()

        assert received.get(timeout=2) == {"data": 3}
        connector.unregister(endpoint, cb=callback)
        assert not listener.is_alive()


@pytest.mark.timeout(5)
def test_redis_connector_register_stream_newest_only_multiple_endpoints_same_cb(
    connected_connector,
):
    connector = connected_connector
    endpoints = [TestStreamEndpoint, TestStreamEndpoint2]
    received = queue.Queue()

    def callback(message, *, a):
        received.put((message, a))

    connector.register(endpoints, cb=callback, newest_only=True, a=1)
    listeners = [
        next(iter(connector._stream_subs._direct_read_subs[endpoint.endpoint])).thread
        for endpoint in endpoints
    ]

    for batch in (1, 2):
        for endpoint in endpoints:
            connector.xadd(endpoint.endpoint, {"data": (batch, endpoint.endpoint)})
        assert {
            tuple(message["data"]): a for message, a in (received.get(timeout=2) for _ in endpoints)
        } == {(batch, endpoint.endpoint): 1 for endpoint in endpoints}

    connector.unregister(endpoints, cb=callback)
    assert all(not listener.is_alive() for listener in listeners)


def test_register_raises_if_no_cb(connected_connector):
    connector = connected_connector
    with pytest.raises(ValueError):
        connector.register("test", cb=None, start_thread=False)


def test_register_stream_raises_if_no_cb(connected_connector):
    connector = connected_connector
    with pytest.raises(ValueError):
        connector.register(TestStreamEndpoint, cb=None, start_thread=False)


def test_register_stream_raises_if_no_topic_nor_pattern(connected_connector):
    connector = connected_connector
    with pytest.raises(ValueError):
        connector.register(None, cb=mock.Mock(), start_thread=False)


@pytest.mark.parametrize("topics", [5, [5, "test"], [5, 5], [None, "test"], None, [None, None]])
def test_register_stream_raises_if_topic_is_not_str_nor_list(connected_connector, topics):
    connector = connected_connector
    with pytest.raises(ValueError):
        connector.register(topics, cb=lambda *args, **kwargs: ..., start_thread=False)


@pytest.mark.parametrize("val", [messages.ScanMessage(point_id=5, scan_id="1234", data={"a": 1})])
def test_lrange_parses_messages(connected_connector, val):
    connected_connector.lpush("test", val)
    res = connected_connector.lrange("test", 0, -1)
    assert isinstance(res[0], messages.ScanMessage)


def test_redis_connector_message_alternated_pass(connected_connector):
    data_original = {
        "mca1": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        "mca2": [10, 9, 8, 7, 6, 5, 4, 3, 2, 1],
    }

    data_to_check = {
        "mca1": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        "mca2": [10, 9, 8, 7, 6, 5, 4, 3, 2, 1],
    }  # same as data_original, but not passed through xadd method

    assert connected_connector.xread(topic="topic") == None
    connected_connector.xadd("topic", data_original)
    msg_received = connected_connector.xread(topic="topic")

    assert msg_received == [data_to_check]
    assert msg_received == [data_original]


def test_lrem(connected_connector: ManagedRedisConnection):
    conn, ep = connected_connector, MessageEndpoints.procedure_execution
    msgs = [
        messages.ProcedureExecutionMessage(
            identifier=_id, queue="primary", args_kwargs=((), {}), execution_id=str(i)
        )
        for i, _id in enumerate(("a", "b", "c"))
    ]
    for msg in msgs:
        conn.rpush(ep(msg.queue).endpoint, msg)
    assert len(conn.lrange(ep("primary").endpoint, 0, -1)) == 3
    conn.lrem(ep(msgs[1].queue).endpoint, 0, msgs[1])
    list_contents = conn.lrange(ep("primary").endpoint, 0, -1)
    assert list_contents == [msgs[0], msgs[2]]


def test_merging_streams_does_not_skip_messages(connected_connector: ManagedRedisConnection):
    connector = connected_connector
    cb_normal = mock.Mock(spec=[])  # spec is here to remove all attributes
    cb_from_start = mock.Mock(spec=[])  # spec is here to remove all attributes

    connector.xadd("test", {"data": 1})
    connector.xadd("test", {"data": 2})

    connector.register(TestStreamEndpoint, cb=cb_normal, start_thread=False, key="normal")
    with pytest.raises(TimeoutError):
        connector.poll_messages(timeout=0.1)
    cb_normal.assert_not_called()

    connector.xadd("test", {"data": 3})
    connector.poll_messages(timeout=1)
    cb_normal.assert_called_once_with({"data": 3}, key="normal")
    cb_normal.reset_mock()

    # Finish the cursor update and pause live reads while checking history migration.
    connector._stop_stream_events_listener_thread.set()
    connector._stream_events_listener_thread.join(timeout=5)
    assert not connector._stream_events_listener_thread.is_alive()
    assert (id_3 := connected_connector._stream_subs.end_id("test")) != "+"

    connector.xadd("test", {"data": 4})
    connector.xadd("test", {"data": 5})
    cb_normal.assert_not_called()
    connector.register(
        TestStreamEndpoint, cb=cb_from_start, from_start=True, start_thread=False, key="from_start"
    )

    connected_connector._read_from_start_streams_and_migrate()
    connector.poll_messages(timeout=0)
    connector.poll_messages(timeout=0)
    connector.poll_messages(timeout=0)

    assert cb_from_start.call_args_list == [
        mock.call({"data": value}, key="from_start") for value in range(1, 4)
    ]

    with pytest.raises(TimeoutError):
        connector.poll_messages(timeout=0)

    assert cb_from_start.call_count == 3
    assert connected_connector._stream_subs.from_start_subs == {}
    assert connected_connector._stream_subs.end_id("test") == id_3

    connector._stop_stream_events_listener_thread.clear()
    connector._stream_events_listener_thread = threading.Thread(
        target=connector._get_stream_messages_loop
    )
    connector._stream_events_listener_thread.start()
    connector.poll_messages(timeout=1)

    assert cb_from_start.call_args_list == [
        mock.call({"data": value}, key="from_start") for value in range(1, 6)
    ]
    assert cb_normal.call_args_list == [
        mock.call({"data": value}, key="normal") for value in (4, 5)
    ]


def test_subs_garbage_collectioon(connected_connector):
    sub1 = mock.MagicMock(spec=[])
    sub2 = mock.MagicMock(spec=[])
    sub3 = mock.MagicMock(spec=[])

    connected_connector.register("test", cb=sub1)
    connected_connector.register("test", cb=sub2)
    connected_connector.register("test", cb=sub3)

    assert len(connected_connector._topics_cb["test"]) == 3
    connected_connector._garbage_collect_cb_refs()
    assert len(connected_connector._topics_cb["test"]) == 3
    del sub2
    gc.collect()
    connected_connector._garbage_collect_cb_refs()
    assert len(connected_connector._topics_cb["test"]) == 2


def test_stream_subs_garbage_collection(connected_connector):
    with mock.patch.object(connected_connector._stream_subs, "move_from_start_to_normal"):
        sub1 = mock.MagicMock(name="mock1", spec=[])
        sub2 = mock.MagicMock(name="mock2", spec=[])
        sub3 = mock.MagicMock(name="mock3", spec=[])

        connected_connector.register(TestStreamEndpoint, cb=sub1)
        connected_connector.register(TestStreamEndpoint, cb=sub2)
        connected_connector.register(TestStreamEndpoint, cb=sub3)

        assert len(connected_connector._stream_subs._subs["test"].subs) == 3
        with connected_connector._stream_subs.lock:
            connected_connector._stream_subs.gc_cb_refs()
        assert len(connected_connector._stream_subs._subs["test"].subs) == 3

        del sub2
        gc.collect()
        with connected_connector._stream_subs.lock:
            connected_connector._stream_subs.gc_cb_refs()

        assert len(connected_connector._stream_subs._subs["test"].subs) == 2

        sub4 = mock.MagicMock(name="mock4", spec=[])
        sub5 = mock.MagicMock(name="mock5", spec=[])

        connected_connector.register(TestStreamEndpoint, cb=sub4, from_start=True)
        connected_connector.register(TestStreamEndpoint, cb=sub5, from_start=True)

        assert len(connected_connector._stream_subs._subs["test"].subs) == 2
        assert len(connected_connector._stream_subs.from_start_subs["test"]) == 2

        del sub4
        del sub3
        gc.collect()
        with connected_connector._stream_subs.lock:
            connected_connector._stream_subs.gc_cb_refs()

        assert len(connected_connector._stream_subs._subs["test"].subs) == 1
        assert len(connected_connector._stream_subs.from_start_subs["test"]) == 1

        sub6 = mock.MagicMock(name="mock6", spec=[])
        connected_connector.register(TestStreamEndpoint, cb=sub6, newest_only=True)

        assert len(connected_connector._stream_subs._subs["test"].subs) == 1
        assert len(connected_connector._stream_subs.from_start_subs["test"]) == 1
        assert len(connected_connector._stream_subs._direct_read_subs["test"]) == 1

        del sub1
        del sub5
        del sub6
        gc.collect()
        with connected_connector._stream_subs.lock:
            connected_connector._stream_subs.gc_cb_refs()

        assert "test" not in connected_connector._stream_subs._subs
        assert "test" not in connected_connector._stream_subs.from_start_subs
        assert "test" not in connected_connector._stream_subs._direct_read_subs
