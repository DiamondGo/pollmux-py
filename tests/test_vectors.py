"""The pinned pollmux-spec vectors (spec/vectors) against this implementation."""

import json
from pathlib import Path

import pytest

from pollmux.protocol import (
    ConnectResponse,
    Frame,
    FrameDecoder,
    FrameTooLarge,
    ProtocolError,
    decode_ws_message,
    encode_frame,
    encode_ws_message,
)
from pollmux.yamux import encode_header

VECTORS = Path(__file__).resolve().parent.parent / "spec" / "vectors"


def load(name):
    return json.loads((VECTORS / name).read_text())


def as_frame(c):
    return Frame(c["type"], bytes.fromhex(c.get("data_hex", "")), c.get("offset"))


def frame_case(f):
    out = {"type": f.type, "data_hex": f.data.hex()}
    if f.offset is not None:
        out["offset"] = f.offset
    return out


def normalise(c):
    out = {"type": c["type"], "data_hex": c.get("data_hex", "")}
    if "offset" in c:
        out["offset"] = c["offset"]
    return out


@pytest.mark.parametrize("c", load("frames.json")["encode"], ids=lambda c: c["name"])
def test_frame_encode(c):
    assert encode_frame(as_frame(c)).hex() == c["hex"]


@pytest.mark.parametrize("c", load("frames.json")["decode"], ids=lambda c: c["name"])
def test_frame_decode(c):
    dec = FrameDecoder(c["max_payload"])
    frames, end = [], None
    body = bytes.fromhex(c["hex"])
    try:
        for i in range(len(body)):
            for f in dec.feed(body[i : i + 1]):
                frames.append(frame_case(f))
                if f.type in (0x03, 0x04):
                    end = "eof"
    except FrameTooLarge:
        end = "too_large"
    if end is None:
        end = "eof" if dec.at_boundary else "truncated"
    assert frames == [normalise(f) for f in c["frames"]]
    assert end == c["end"]


@pytest.mark.parametrize("c", load("ws_messages.json")["cases"], ids=lambda c: c["name"])
def test_ws_messages(c):
    msg = bytes.fromhex(c["hex"])
    if not c["valid"]:
        with pytest.raises(ProtocolError):
            decode_ws_message(msg)
        return
    f = decode_ws_message(msg)
    assert frame_case(f) == normalise(c)
    assert encode_ws_message(f) == msg


def connect_ok_cases():
    return [c for c in load("connect.json")["cases"] if c["response"]["status"] == 200]


@pytest.mark.parametrize("c", connect_ok_cases(), ids=lambda c: c["name"])
def test_connect_responses_are_accepted(c):
    """Every response the reference server produces passes client validation."""
    obj = {k: v for k, v in c["response"].items() if k != "status"}
    obj.update(protocol_version=1, session_id="0123456789abcdef0123456789abcdef")
    cr = ConnectResponse.from_json(obj)
    cr.validate()
    assert cr.poll_mode == c["response"]["poll_mode"]
    assert cr.meta == c["response"].get("meta", {})


@pytest.mark.parametrize("c", load("yamux.json")["frames"], ids=lambda c: c["name"])
def test_yamux_frames(c):
    got = encode_header(c["type"], c["flags"], c["stream_id"], c["length"]) + bytes.fromhex(c["payload_hex"])
    assert got.hex() == c["hex"]
