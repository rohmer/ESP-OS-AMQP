"""Compare C++ wire vectors with independent Pika AMQP 0-9-1 encoders/decoders."""
import argparse
from datetime import datetime
from decimal import Decimal
import subprocess
import struct
import sys

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("executable")
parser.add_argument("--pika-path")
args = parser.parse_args()
if args.pika_path:
    sys.path.insert(0, args.pika_path)
try:
    import pika
    from pika import data, frame, spec
except ImportError as error:
    parser.error("Pika is required for this independent oracle; install pika or pass --pika-path: " + str(error))

output = subprocess.check_output([args.executable], text=True, timeout=20)
vectors = {name: bytes.fromhex(encoded) for name, encoded in (line.split() for line in output.splitlines())}
properties = pika.BasicProperties(
    content_type="text/plain", content_encoding="utf-8",
    headers={"source": "sensor", "counter": -7, "enabled": True},
    delivery_mode=2, priority=9, correlation_id="correlation", reply_to="reply",
    expiration="5000", message_id="message", timestamp=1700000000,
    type="type", user_id="user", app_id="app", cluster_id="")

expected = {
    "PROPERTIES": b"".join(properties.encode()),
    "HEADER_FRAME": frame.Header(1, 5, properties).marshal(),
    "METHOD_FRAME": frame.Method(1, spec.Basic.Ack(delivery_tag=0x0102030405060708, multiple=True)).marshal(),
    "BODY_FRAME": frame.Body(1, b"\x00\xff\xce\x01\x02").marshal(),
    "HEARTBEAT": frame.Heartbeat().marshal(),
}
for name, encoded in expected.items():
    if vectors[name] != encoded:
        raise AssertionError(f"{name}: C++={vectors[name].hex()} Pika={encoded.hex()}")
if vectors["CONTENT_HEADER"] != expected["HEADER_FRAME"][7:-1]:
    raise AssertionError("content-header payload differs")

# Construct every table field independently from the RabbitMQ field-table wire
# definitions. Pika 1.3.x swaps b/B signedness, treats l as unsigned and truncates
# f/d to integers when decoding; those known limitations are not our oracle.
def short(value):
    encoded = value.encode("utf-8")
    return struct.pack(">B", len(encoded)) + encoded

def long(value):
    return struct.pack(">I", len(value)) + value

def field(name, tag, value=b""):
    return short(name) + tag + value

table_entries = b"".join([
    field("bool", b"t", struct.pack(">B", 1)),
    field("i8", b"b", struct.pack(">b", -128)),
    field("u8", b"B", struct.pack(">B", 255)),
    field("i16", b"s", struct.pack(">h", -32768)),
    field("u16", b"u", struct.pack(">H", 65535)),
    field("i32", b"I", struct.pack(">i", -2147483648)),
    field("u32", b"i", struct.pack(">I", 4294967295)),
    field("i64", b"l", struct.pack(">q", -0x0102030405060708)),
    field("float", b"f", struct.pack(">f", 1.25)),
    field("double", b"d", struct.pack(">d", -2.5)),
    field("decimal", b"D", struct.pack(">Bi", 2, -123)),
    field("text", b"S", long(b"hello")),
    field("binary", b"x", long(b"\x00\xff")),
    field("timestamp", b"T", struct.pack(">Q", 1700000000)),
    field("nested", b"F", long(field("ready", b"t", b"\x01"))),
    field("array", b"A", long(b"V" + b"I" + struct.pack(">i", -3) + b"S" + long(b"item"))),
    field("nothing", b"V"),
])
assert vectors["TABLE"] == long(table_entries), "independent typed-table wire bytes differ"

decoded, consumed = data.decode_table(vectors["TABLE"], 0)
assert consumed == len(vectors["TABLE"])
assert decoded["bool"] is True
assert decoded["i16"] == -32768 and decoded["u16"] == 65535
assert decoded["i32"] == -2147483648 and decoded["u32"] == 4294967295
assert decoded["decimal"] == Decimal("-1.23")
assert decoded["text"] == "hello" and decoded["binary"] == b"\x00\xff"
assert decoded["timestamp"] == datetime(2023, 11, 14, 22, 13, 20)
assert decoded["nested"] == {"ready": True}
assert decoded["array"] == [None, -3, "item"] and decoded["nothing"] is None
print(f"AMQP_PIKA_CODEC_OK pika={pika.__version__} exact_vectors={len(expected) + 1} typed_table_fields={len(decoded)}")
