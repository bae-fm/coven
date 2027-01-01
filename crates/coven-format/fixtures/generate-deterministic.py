"""Generate format-1 fixtures independently of Rust, using hashlib/hmac and libsodium.

Run with Python 3 and libsodium installed. All keys, seeds and fixed nonces are
public test material. With no argument it rewrites the fixtures beside it; with
a directory argument it writes them there instead, which is how
`lib_tests::every_object_and_snapshot_section_has_pinned_bytes` compares this
generator's output with the checked-in bytes.

Admin frames and codes are independently encoded from D2/D6/D13. Write and
snapshot plaintext frames come from v1.hex. Every sealed object, anonymous
box and signature is calculated here, including the outer writes slot and floor.

Ana's stable id is 0x4d repeated. Her original pair has signing and sealing
seeds 0x33, her replacement pair 0x34; Ben (0x42 repeated) has seeds 0x35.
"""

import ctypes as c
import ctypes.util
import hashlib
import hmac
import os
import sys
from pathlib import Path

ANA = bytes([0x4D]) * 16
BEN = bytes([0x42]) * 16
STORE = bytes([0x10]) * 16
CIRCLE = bytes([2]) * 16
STORE_TEXT = b"10101010-1010-1010-1010-101010101010/"


def context(*fields):
    return b"".join(len(field).to_bytes(8, "big") + field for field in fields)


def derive(secret, label):
    extracted = hmac.digest(bytes(32), secret, "sha256")
    return hmac.digest(extracted, context(label) + b"\x01", "sha256")


def encryption_key(value):
    return derive(bytes([value]) * 32, b"coven/encryption/v1")


def authorship_key(value):
    return derive(bytes([value]) * 32, b"coven/row-authorship/v1")


def checked(result):
    if result != 0:
        raise RuntimeError(f"libsodium failed: {result}")


# D2 primitives.
def u8(value):
    return value.to_bytes(1, "big")


def u16(value):
    return value.to_bytes(2, "big")


def u32(value):
    return value.to_bytes(4, "big")


def u64(value):
    return value.to_bytes(8, "big")


def text(value):
    return u32(len(value)) + value


def collection(items):
    return u32(len(items)) + b"".join(items)


def write_id(device, number):
    return u64(device) + u64(number)


def timestamp(ms, counter, device):
    return ms.to_bytes(6, "big") + u16(counter) + u64(device)


def store_audience():
    return b"\x00"


def circle_audience(circle):
    return b"\x01" + circle


def snapshot_id(audience, device, number):
    return audience + u64(device) + u64(number)


def snapshot_file(device, number, after, through, key, sealed, rows):
    """A file, as the announcement of its snapshot names it."""
    return (u64(device) + u64(number) + u64(after) + u64(through) + key + u64(len(sealed))
            + u64(rows) + hashlib.sha256(sealed).digest())


def last_claim(device, number, digest):
    assert (number == 0) == (digest is None)
    return frame(6, b"\x0b" + u64(device) + u64(number)
                 + (b"\x00" if digest is None else b"\x01" + digest))


def frame(kind, payload):
    return u8(kind) + u16(1) + u32(len(payload)) + payload


def chunk(sodium, key, path, prefix, section, index, plaintext):
    fields = (path, prefix, section.to_bytes(8, "big"), index.to_bytes(8, "big"))
    digest = hashlib.sha256(plaintext).digest()
    nonce = hmac.digest(key, context(b"coven/object-nonce/v2", *fields, digest), "sha256")[:24]
    return sealed_chunk(sodium, key, path, prefix, section, index, plaintext, nonce)


def sealed_chunk(sodium, key, path, prefix, section, index, plaintext, nonce):
    fields = (path, prefix, section.to_bytes(8, "big"), index.to_bytes(8, "big"))
    aad = context(b"coven/object-chunk/v1", *fields)
    ciphertext = c.create_string_buffer(len(plaintext) + 16)
    length = c.c_ulonglong()
    checked(sodium.crypto_aead_xchacha20poly1305_ietf_encrypt(
        ciphertext, c.byref(length), plaintext, len(plaintext), aad, len(aad),
        None, nonce, key,
    ))
    assert length.value == len(ciphertext)
    return len(plaintext).to_bytes(4, "big") + nonce + ciphertext.raw


def signing_public(sodium, seed):
    public = c.create_string_buffer(32)
    secret = c.create_string_buffer(64)
    checked(sodium.crypto_sign_seed_keypair(public, secret, bytes([seed]) * 32))
    return public.raw


def sealing_public(sodium, seed):
    public = c.create_string_buffer(32)
    checked(sodium.crypto_scalarmult_base(public, bytes([seed]) * 32))
    return public.raw


def pair(sodium, seed):
    """D2 `MemberKeys`: the signing then the sealing public key."""
    return signing_public(sodium, seed) + sealing_public(sodium, seed)


def anonymous_box(sodium, kind, path, prefix, plaintext, seed, ephemeral_seed, nonce):
    return box_with(
        sodium,
        lambda sender, recipient: context(
            b"coven/sealed-box/v1", kind, path, prefix, sender, recipient),
        plaintext, seed, ephemeral_seed, nonce)


def own_copy(sodium, circle, key_id, key_bytes, member, seed, ephemeral_seed, nonce):
    """D9/D11 own copy: a circle key sealed to its member by the joining phone,
    bound to the store and the box's routing, not to any slot. Returns the box
    as the wire carries it: routing, ephemeral key and nonce, the ciphertext's
    length, the ciphertext and tag."""
    routing = b"\x01" + circle + key_id + member + sealing_public(sodium, seed)
    plaintext = circle + key_id + key_bytes
    sealed = box_with(
        sodium,
        lambda sender, recipient: context(
            b"coven/own-copy/v1", b"circle", STORE + routing, sender, recipient),
        plaintext, seed, ephemeral_seed, nonce)
    return routing + sealed[:56] + u32(len(plaintext)) + sealed[56:]


def box_with(sodium, box_context_of, plaintext, seed, ephemeral_seed, nonce):
    recipient = sealing_public(sodium, seed)
    ephemeral = bytes([ephemeral_seed]) * 32
    sender = sealing_public(sodium, ephemeral_seed)
    shared = c.create_string_buffer(32)
    checked(sodium.crypto_scalarmult(shared, ephemeral, recipient))
    box_context = box_context_of(sender, recipient)
    extracted = hmac.digest(bytes(32), shared.raw, "sha256")
    key = hmac.digest(extracted, box_context + b"\x01", "sha256")
    nonce = bytes([nonce]) * 24
    ciphertext = c.create_string_buffer(len(plaintext) + 16)
    length = c.c_ulonglong()
    checked(sodium.crypto_aead_xchacha20poly1305_ietf_encrypt(
        ciphertext, c.byref(length), plaintext, len(plaintext),
        box_context, len(box_context), None, nonce, key,
    ))
    assert length.value == len(ciphertext)
    return sender + nonce + ciphertext.raw


def key_copy(sodium, path, audience, key_id, plaintext, seed, ephemeral_seed, nonce):
    """A copy slot addressed to Ana's exact credential (D9, D11)."""
    recipient = sealing_public(sodium, seed)
    prefix = bytes([33, 0, 1, 2]) + bytes([1]) * 16 + b"\x01" + audience + key_id + ANA + recipient
    kind = b"circle" if audience[0] == 1 else b"store"
    sealed = anonymous_box(sodium, kind, path, prefix, plaintext, seed, ephemeral_seed, nonce)
    prefix += sealed[:56] + u32(len(plaintext)) + sealed[56:]
    slot_number = int(path.rsplit(b"/", 1)[1])
    plaintext = slot_header(slot_number, slot_number) + frame(16, b"")
    return signed(sodium, path, prefix + chunk(sodium, encryption_key(17), path, prefix, 0, 0, plaintext))


def signature(sodium, message, seed):
    public = c.create_string_buffer(32)
    secret = c.create_string_buffer(64)
    checked(sodium.crypto_sign_seed_keypair(public, secret, bytes([seed]) * 32))
    result = c.create_string_buffer(64)
    length = c.c_ulonglong()
    checked(sodium.crypto_sign_detached(
        result, c.byref(length), message, len(message), secret,
    ))
    assert length.value == 64
    return result.raw


def signed(sodium, path, body, seed=0x33):
    message = context(b"coven/object-signature/v1", path, hashlib.sha256(body).digest())
    return body + signature(sodium, message, seed)


def single_chunk(sodium, kind, key_id, key, path, plaintext, nonce, seed):
    """A join request with a fixed test nonce (D9)."""
    prefix = bytes([kind, 0, 1]) + key_id
    return signed(sodium, path, prefix + sealed_chunk(
        sodium, key, path, prefix, 0, 0, plaintext, bytes([nonce]) * 24), seed)


# D5 part records and their D11 authorship leaves, parsed independently of Rust.
class Reader:
    def __init__(self, data):
        self.data = data
        self.at = 0

    def take(self, n):
        piece = self.data[self.at:self.at + n]
        assert len(piece) == n, "truncated"
        self.at += n
        return piece

    def int(self, n):
        return int.from_bytes(self.take(n), "big")

    def blob(self):
        return self.take(self.int(4))

    def span(self, parse):
        start = self.at
        parse(self)
        return self.data[start:self.at]


def parse_audience(r):
    if r.int(1) == 1:
        r.take(16)


def parse_row(r):
    r.blob()
    r.blob()
    parse_audience(r)


def parse_value(r):
    tag = r.int(1)
    if tag in (1, 2):
        r.take(8)
    elif tag in (3, 4):
        r.blob()


def parse_names(r):
    for _ in range(r.int(4)):
        r.blob()


def parse_column_value(r):
    parse_value(r)
    for _ in range(r.int(4)):
        parse_names(r)
        r.blob()
        parse_names(r)
        parse_row(r)
        r.take(8)


def parse_columns(r):
    """A map<name, ColumnValue>: each name with its length field, then its value."""
    return [(r.span(lambda r: r.blob()), r.span(parse_column_value)) for _ in range(r.int(4))]


def parse_change_id(r):
    r.take(16)
    parse_row(r)


def parse_option(r, parse):
    if r.int(1) == 1:
        parse(r)


def parse_sources(r):
    parse_option(r, parse_change_id)
    for _ in range(r.int(4)):
        r.blob()
        parse_change_id(r)
        r.blob()


def parse_change(r):
    generation = r.int(8)
    operation = r.int(1)
    columns = parse_columns(r) if operation in (0, 1) else []
    return generation, operation, columns


def parse_execution(r, own=None):
    """D5: each step is `sequence | change | half`, its change `0` for
    exactly the row change's own (`own`, its bytes) or `1 | change`. The
    returned steps are expanded to `sequence | change | half`, as
    their D11 leaves encode them."""
    steps = []
    for _ in range(r.int(4)):
        sequence = r.take(4)
        tag = r.int(1)
        if tag == 0:
            assert own is not None, "an execution record has no own change"
            change = own
        else:
            assert tag == 1
            change = r.span(parse_change)
            assert change != own, "the own change is written once"
        steps.append(sequence + change + r.take(1))
    parse_sources(r)
    return steps


def record_leaves(kind, payload):
    """D11: an insert's creation marker and cells, an update's cells, a
    delete's marker, then one leaf per operation; dismissals have none."""
    r = Reader(payload)
    if kind == 3:
        return []
    row = r.span(parse_row)
    leaves = []
    own = None
    if kind == 2:
        start = r.at
        generation, operation, columns = parse_change(r)
        own = r.data[start:r.at]
        # Only a delete carries the cells it replaced (D5.5).
        if operation == 2:
            for _ in range(r.int(4)):
                r.blob()
                parse_value(r)
        parse_sources(r)
        creator = r.span(lambda r: parse_option(r, parse_change_id))
        if operation == 0:
            leaves.append(b"\x00" + row + u64(generation) + creator)
        for column, value in columns:
            leaves.append(b"\x01" + row + u64(generation) + u8(operation) + column + value)
        if operation == 2:
            leaves.append(b"\x02" + row + u64(generation))
    else:
        assert kind == 13
    leaves.extend(b"\x03" + row + step for step in parse_execution(r, own))
    assert r.at == len(payload), "trailing record bytes"
    return leaves


def part_leaves(plaintext):
    leaves = []
    r = Reader(plaintext)
    while r.at < len(plaintext):
        kind = r.int(1)
        assert r.int(2) == 1
        leaves.extend(record_leaves(kind, r.blob()))
    return leaves


def authorship_root(key, leaves):
    """RFC 6962's split: the left subtree holds the largest power of two below
    the count. Leaves are keyed with the audience key; branches are not."""
    if not leaves:
        return hashlib.sha256(b"\x02").digest()
    if len(leaves) == 1:
        return hmac.digest(key, b"\x00" + leaves[0], "sha256")
    left = 1
    while left * 2 < len(leaves):
        left *= 2
    return hashlib.sha256(b"\x01" + authorship_root(key, leaves[:left])
                          + authorship_root(key, leaves[left:])).digest()


def part_lengths(header):
    """Each part's plaintext length, from a D5 header frame."""
    r = Reader(header)
    assert r.int(1) == 1 and r.int(2) == 1
    r.take(4 + 32)
    r.take(8)
    r.take(4 + 1)
    lengths = []
    for _ in range(r.int(4)):
        parse_audience(r)
        r.take(8)
        lengths.append(r.int(8))
    return lengths


# D6 admin frames and D9 slot header.
def slot_header(slot, claim):
    return frame(14, u64(1) + u64(claim) + ANA + u64(slot - 1))


def bounded_slot(sodium, slot, kind, plaintext, claim=None):
    path = STORE_TEXT + b"seq/" + str(slot).encode()
    prefix = bytes([33, 0, 1, kind]) + bytes([1]) * 16 + b"\x00"
    body = slot_header(slot, slot if claim is None else claim) + plaintext
    return signed(sodium, path, prefix + chunk(sodium, encryption_key(17), path, prefix, 0, 0, body))


def seal_writes_slot(sodium, slot, claim, writes):
    path = STORE_TEXT + b"seq/" + str(slot).encode()
    prefix = bytes([33, 0, 1, 1]) + bytes([1]) * 16 + b"\x00"
    plaintext = slot_header(slot, claim) + u64(len(writes))
    plaintext += b"".join(u64(len(write)) + write for write in writes)
    body = prefix
    for index, start in enumerate(range(0, len(plaintext), 65536)):
        body += chunk(sodium, encryption_key(17), path, prefix, 0, index, plaintext[start:start + 65536])
    return signed(sodium, path, body)


def new_circle(circle, key, key_bytes, name):
    """D6 `NewCircle`: the circle an admission makes and its key's commitment."""
    return (bytes([circle]) * 16 + text(name) + u32(2) + bytes([key]) * 16
            + hashlib.sha256(bytes([key_bytes]) * 32).digest())


def created_circle():
    """Ana's private circle, which the creation makes; its key's bytes are 21 repeated."""
    return new_circle(10, 11, 21, b"A")


def admitted_circle():
    """The circle Ben's admission makes; its key's bytes are 19 repeated."""
    return new_circle(6, 7, 19, b"B")


def recovered_circle():
    """The circle Ana's recovery makes; its key's bytes are 20 repeated."""
    return new_circle(8, 9, 20, b"R")


def recovered_circle_copy(sodium):
    """Ana's own copy of her recovery circle's key, sealed to her replacement pair."""
    return own_copy(sodium, bytes([8]) * 16, bytes([9]) * 16, bytes([20]) * 32,
                    ANA, 0x34, 0x59, 0x48)


def changes(sodium):
    """`test_utils::store_changes`, in canonical tag order."""
    initial_hash = hashlib.sha256(bytes([17]) * 32).digest()
    s3_key = b"\x01" + text(b"fixture-access-key")
    return [
        b"\x00" + STORE + text(b"S") + pair(sodium, 0x33) + text(b"D")
        + bytes([1]) * 16 + initial_hash + text(b"A") + created_circle() + collection([]),
        b"\x01" + BEN + pair(sodium, 0x35) + b"\x01" + b"\x00" + text(b"member@example.test")
        + u64(2) + text(b"D") + text(b"P") + admitted_circle(),
        b"\x02" + BEN,
        b"\x03" + ANA + b"\x00",
        b"\x04" + text(b"D") + b"\x00" + b"\x00",
        b"\x05" + u64(2),
        b"\x06" + CIRCLE + text(b"C") + u32(2) + bytes([1]) * 16 + initial_hash,
        b"\x07" + CIRCLE + text(b"N"),
        b"\x08" + CIRCLE,
        b"\x09" + CIRCLE + ANA,
        b"\x0a" + CIRCLE + ANA + bytes([5]) * 16 + bytes([0xB3]) * 32,
        b"\x0b" + u32(2) + u64(7),
        b"\x0d" + u64(8),
        b"\x0e" + ANA + b"\x01" + text(b"replacement-key"),
        b"\x0f" + store_audience() + bytes([3]) * 16 + bytes([0x91]) * 32,
        b"\x0f" + circle_audience(CIRCLE) + bytes([4]) * 16 + bytes([0xA2]) * 32,
        b"\x10" + ANA + pair(sodium, 0x33) + pair(sodium, 0x34),
        b"\x11" + text(b"N"),
        b"\x12" + bytes([0x55]) * 16 + text(b"dan@example.org"),
        b"\x13" + bytes([0x55]) * 16,
        b"\x14" + ANA + pair(sodium, 0x33) + pair(sodium, 0x34) + b"\x01" + b"\x01"
        + text(b"recovered-key") + u64(3) + text(b"D") + recovered_circle(),
        b"\x15" + s3_key,
    ]


def join_request(sodium):
    """Ana's request answering the re-binding invite with her replacement pair."""
    # The joiner is a member's new keys: tag 0 and the circle the recovery makes.
    return frame(9, bytes([0x55]) * 16 + ANA + pair(sodium, 0x34) + u64(3) + text(b"D") + b"\x00"
                 + recovered_circle() + recovered_circle_copy(sodium))


def pairing_request(sodium):
    """The laptop's request answering a pairing with its fresh pair: the same
    request as the invite's, for the pairing's id, with the joiner tag 2."""
    return frame(9, bytes([0x57]) * 16 + ANA + pair(sodium, 0x34) + u64(3) + text(b"D") + b"\x02")


def objects(sodium):
    return [frame(4, change) for change in changes(sodium)] + [join_request(sodium)]


# D13 codes.
def crc32c(data):
    crc = 0xFFFFFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82F63B78 if crc & 1 else 0)
    return crc ^ 0xFFFFFFFF


def code_text(prefix, data):
    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
    bits = "".join(f"{byte:08b}" for byte in data + crc32c(data).to_bytes(4, "big"))
    bits += "0" * (-len(bits) % 5)
    return prefix + "".join(alphabet[int(bits[i:i + 5], 2)] for i in range(0, len(bits), 5))


def s3_location():
    """The storage part's S3 location: provider 0, bucket, region, no endpoint,
    no profile."""
    return u8(0) + text(b"bucket") + text(b"region") + u8(0) + u8(0)


def restore_code():
    """Ana's id with her unchanged private-pair blob, and the S3 location with no key."""
    keys = b"CVMK\x01" + bytes([0x33]) * 64
    return frame(10, STORE + ANA + text(keys) + text(s3_location() + u8(0)))


def invite_code():
    """A re-binding invite fixing Ana's existing id, so it admits a member's new
    keys (byte 1), for the S3 location with the key made for it."""
    storage = s3_location() + text(b"id") + text(b"secret")
    return frame(11, STORE + text(b"S") + text(b"A") + b"\x01" + u64(86400) + bytes([0x55]) * 16 + ANA
                 + bytes([0x66]) * 32 + bytes([1]) * 16 + u64(1) + u64(12) + text(storage))


PAIRING_PATH = STORE_TEXT + b"join-requests/1/57575757-5757-5757-5757-575757575757"
S3_KEY = text(b"id") + text(b"secret")


def pairing_code(storage):
    """A pairing code (kind 18) for Ana's member, shown by device one: no keys,
    only the secret that derives the request's key."""
    return frame(18, STORE + u64(1800) + bytes([0x57]) * 16 + ANA + bytes([0x67]) * 32 + u64(1)
                 + text(storage))


def pairing_codes():
    """The QR code with the S3 key, the shareable text without it, and Dropbox's
    shared-folder location (D13)."""
    dropbox = u8(1) + u8(1) + text(b"4815162342") + u8(1) + text(b"ana@example.com")
    return [pairing_code(s3_location() + u8(1) + S3_KEY),
            pairing_code(s3_location() + u8(0)),
            pairing_code(dropbox)]


def handover(sodium):
    """Ana's pair sealed to the laptop's request key (seed 0x34), at the
    request's path, under `coven/handover/v1` (D8, D11)."""
    prefix = bytes([41, 0, 1])
    recipient = sealing_public(sodium, 0x34)
    ephemeral = bytes([0x58]) * 32
    sender = sealing_public(sodium, 0x58)
    shared = c.create_string_buffer(32)
    checked(sodium.crypto_scalarmult(shared, ephemeral, recipient))
    box_context = context(b"coven/handover/v1", PAIRING_PATH, prefix, sender, recipient)
    extracted = hmac.digest(bytes(32), shared.raw, "sha256")
    key = hmac.digest(extracted, box_context + b"\x01", "sha256")
    nonce = bytes([0x47]) * 24
    plaintext = ANA + text(b"CVMK\x01" + bytes([0x33]) * 64)
    ciphertext = c.create_string_buffer(len(plaintext) + 16)
    length = c.c_ulonglong()
    checked(sodium.crypto_aead_xchacha20poly1305_ietf_encrypt(
        ciphertext, c.byref(length), plaintext, len(plaintext),
        box_context, len(box_context), None, nonce, key,
    ))
    assert length.value == len(ciphertext)
    return prefix + sender + nonce + ciphertext.raw


def invite_end():
    """The marker of an invite that expired at 1,700,000,000, kept a week more."""
    return bytes([37]) + u16(1) + u64(1_700_000_000 + 7 * 24 * 3600)


def device_gone():
    """The marker of a device gone for good: its kind and format alone."""
    return bytes([40]) + u16(1)


def keychain_restore_code():
    """D13 saved restore code (kind 17): the store's name as the saving device had
    it, the slot that set it, then a whole restore code frame."""
    return frame(17, text(b"Family") + u64(41) + text(restore_code()))


FILE_ID = bytes([0x11]) * 16
FILE_KEY = bytes([0x77]) * 32
FILE_PATH = STORE_TEXT + b"files/1/11111111-1111-1111-1111-111111111111"
FILE_SIZE = 65_536 + 29


def file_object(sodium):
    """D12 "The object": the 11-byte header, then each 64 KiB chunk of the
    `i % 251` plaintext sealed under the file's key, its nonce its index."""
    plaintext = bytes(i % 251 for i in range(FILE_SIZE))
    header = u8(38) + u16(1) + u64(FILE_SIZE)
    body = header
    for index, start in enumerate(range(0, FILE_SIZE, 65536)):
        piece = plaintext[start:start + 65536]
        aad = context(b"coven/file-chunk/v1", FILE_PATH, header, u64(index))
        ciphertext = c.create_string_buffer(len(piece) + 16)
        length = c.c_ulonglong()
        checked(sodium.crypto_aead_xchacha20poly1305_ietf_encrypt(
            ciphertext, c.byref(length), piece, len(piece), aad, len(aad),
            None, index.to_bytes(24, "big"), FILE_KEY,
        ))
        assert length.value == len(ciphertext)
        body += ciphertext.raw
    return body


def file_reference():
    """D12 "Coordinates": the object's path, then the `file` coordinates text."""
    return (FILE_PATH.decode() + "\n"
            + f"file 1 11111111-1111-1111-1111-111111111111 {FILE_KEY.hex()}\n")


def confirmation_number(invite, keys):
    """D11 "Confirmation numbers": the first 8 bytes of the hash, modulo 1,000,000."""
    digest = hashlib.sha256(context(b"coven/confirmation-number/v1", invite, keys)).digest()
    return int.from_bytes(digest[:8], "big") % 1_000_000


def confirmation_numbers(sodium):
    """One line per case: the invite id, the request's `MemberKeys`, the number."""
    cases = [(bytes([0x55]) * 16, 0x33), (bytes([0x55]) * 16, 0x34), (bytes([0x56]) * 16, 0x33)]
    return "".join(
        f"{invite.hex()} {pair(sodium, seed).hex()} {confirmation_number(invite, pair(sodium, seed))}\n"
        for invite, seed in cases)


def load_sodium():
    # COVEN_LIBSODIUM names the library to load: Bazel's test passes the
    # build's own copy.
    library = os.environ.get("COVEN_LIBSODIUM") or ctypes.util.find_library("sodium")
    # On macOS ctypes searches /usr/local/lib but not Apple-silicon Homebrew's
    # /opt/homebrew/lib, so only Homebrew's own Python finds libsodium there.
    homebrew = Path("/opt/homebrew/lib/libsodium.dylib")
    if library is None and sys.platform == "darwin" and homebrew.exists():
        library = str(homebrew)
    if library is None:
        raise RuntimeError("libsodium is required to generate these fixtures")
    sodium = c.CDLL(library)
    if sodium.sodium_init() < 0:
        raise RuntimeError("libsodium initialization failed")
    # Declare pointer and 64-bit length arguments explicitly on every platform.
    pointer, length = c.c_void_p, c.c_ulonglong
    sodium.crypto_aead_xchacha20poly1305_ietf_encrypt.argtypes = [
        pointer, pointer, pointer, length, pointer, length, pointer, pointer, pointer,
    ]
    sodium.crypto_sign_seed_keypair.argtypes = [pointer, pointer, pointer]
    sodium.crypto_sign_detached.argtypes = [pointer, pointer, pointer, length, pointer]
    sodium.crypto_scalarmult_base.argtypes = [pointer, pointer]
    sodium.crypto_scalarmult.argtypes = [pointer, pointer, pointer]

    return sodium


def admission(sodium):
    """Ana's device admitting Ben at slot 4 and registering his device 2, its
    prefix carrying his copy of the store key at index 0, then his own copy of
    the circle key the admission introduces, flagged present (D6, D9, D11)."""
    path = STORE_TEXT + b"seq/4"
    key_id = bytes([1]) * 16
    routing = b"\x00" + key_id + BEN + sealing_public(sodium, 0x35)
    fixed = bytes([33, 0, 1, 4]) + key_id
    sealed = anonymous_box(sodium, b"store", path, fixed + u32(0) + routing,
                           key_id + bytes([17]) * 32, 0x35, 0x57, 0x46)
    own = own_copy(sodium, bytes([6]) * 16, bytes([7]) * 16, bytes([19]) * 32,
                   BEN, 0x35, 0x58, 0x47)
    prefix = fixed + u32(1) + routing + sealed[:56] + u32(48) + sealed[56:] + b"\x01" + own
    plaintext = slot_header(4, 4) + frame(4, changes(sodium)[1])
    body = chunk(sodium, encryption_key(17), path, prefix, 0, 0, plaintext)
    return signed(sodium, path, prefix + body)


def creation(sodium):
    """Ana's device creating the store at slot 1: the entry registers her and
    her device and makes her private circle, and the prefix carries her copy
    of the store key at index 0 and of her circle's first key at index 1
    (D6, D9, D11)."""
    path = STORE_TEXT + b"seq/1"
    key_id = bytes([1]) * 16
    routing = b"\x00" + key_id + ANA + sealing_public(sodium, 0x33)
    fixed = bytes([33, 0, 1, 4]) + key_id
    sealed = anonymous_box(sodium, b"store", path, fixed + u32(0) + routing,
                           key_id + bytes([17]) * 32, 0x33, 0x55, 0x44)
    circle, circle_key = bytes([10]) * 16, bytes([11]) * 16
    circle_routing = b"\x01" + circle + circle_key + ANA + sealing_public(sodium, 0x33)
    circle_plain = circle + circle_key + bytes([21]) * 32
    circle_sealed = anonymous_box(sodium, b"circle", path, fixed + u32(1) + circle_routing,
                                  circle_plain, 0x33, 0x5A, 0x49)
    prefix = (fixed + u32(2) + routing + sealed[:56] + u32(48) + sealed[56:]
              + circle_routing + circle_sealed[:56] + u32(len(circle_plain))
              + circle_sealed[56:] + b"\x00")
    plaintext = slot_header(1, 1) + frame(4, changes(sodium)[0])
    body = chunk(sodium, encryption_key(17), path, prefix, 0, 0, plaintext)
    return signed(sodium, path, prefix + body)


def copies(sodium):
    store_key_id = bytes([1]) * 16
    store = key_copy(sodium, STORE_TEXT + b"seq/2", b"\x00", store_key_id,
                     store_key_id + bytes([17]) * 32, 0x33, 0x55, 0x44)
    circle_key_id = bytes([3]) * 16
    circle = key_copy(sodium, STORE_TEXT + b"seq/8", b"\x01" + CIRCLE, circle_key_id,
                      CIRCLE + circle_key_id + bytes([18]) * 32, 0x34, 0x56, 0x45)
    return store, circle


def listed_rows(header):
    """How many rows a store snapshot lists, from its header frame's counts."""
    # The frame's kind, version and length, the id and the schema version.
    counts = 7 + len(snapshot_id(store_audience(), 1, 1)) + 4
    return int.from_bytes(header[counts + 16:counts + 24], "big")


def main():
    sodium = load_sodium()
    directory = Path(__file__).resolve().parent
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else directory
    pinned = [bytes.fromhex(line) for line in (directory / "v1.hex").read_text().splitlines()]
    # The object frames come first; the write header (kind 1) starts the rest.
    rest_at = next(i for i, frame_ in enumerate(pinned) if frame_[0] == 1)
    frames = objects(sodium) + pinned[rest_at:]
    (out / "v1.hex").write_text("".join(frame_.hex() + "\n" for frame_ in frames))

    path = b"coven/write/" + STORE_TEXT + b"1/3"
    # The write prefix (kind 32) follows the plaintext frames; its header and
    # part chunks follow it, then the snapshot prefix (kind 34) and its chunks.
    write_at = next(i for i, frame_ in enumerate(frames) if frame_[0] == 32)
    snapshot_at = next(i for i, frame_ in enumerate(frames) if frame_[0] == 34)
    prefix = frames[write_at]
    header = frames[write_at + 1]
    assert header[0] == 1
    # The store part uses the store key (bytes 17), the circle part key 18.
    part_keys = [17, 18]
    header_chunk = chunk(sodium, encryption_key(17), path, prefix, 0, 0, header)
    pieces, at = [], write_at + 2
    for length in part_lengths(header):
        count = -(-length // 65536)
        pieces.append(frames[at:at + count])
        at += count
    assert at == snapshot_at
    roots = [authorship_root(authorship_key(key), part_leaves(b"".join(part)))
             for key, part in zip(part_keys, pieces)]
    tail = b"".join(roots) + signature(sodium, context(
        b"coven/write-header-signature/v1", path, prefix, header_chunk, b"".join(roots)), 0x33)
    body = prefix + header_chunk + tail
    for section, (key, part) in enumerate(zip(part_keys, pieces), 1):
        for index, frame_ in enumerate(part):
            body += chunk(sodium, encryption_key(key), path, prefix, section, index, frame_)
    write = signed(sodium, path, body)

    path = b"coven/write/" + STORE_TEXT + b"1/4"
    prefix = bytes([32, 0, 1]) + bytes([1]) * 16 + collection([])
    header = frame(1, write_id(1, 4) + timestamp(8, 0, 1) + u64(5) + u32(2) + b"\x02" + collection([]))
    header_chunk = chunk(sodium, encryption_key(17), path, prefix, 0, 0, header)
    tail = signature(sodium, context(b"coven/write-header-signature/v1", path, prefix, header_chunk, b""), 0x33)
    migration = signed(sodium, path, prefix + header_chunk + tail)

    entry_object = creation(sodium)
    # The inner object remains fixed when the batch claims another slot.
    writes_slot = seal_writes_slot(sodium, 6, 5, [write, migration])
    # Separate histories whose covered writes were refused or ignored by reset.
    refused_slot = seal_writes_slot(sodium, 9, 8, [write, migration])
    reset_ignored_slot = seal_writes_slot(sodium, 10, 9, [write, migration])

    # Snapshot chunks use random nonces; these fixed ones are public test data.
    path = STORE_TEXT + b"snapshots/store/1/1"
    prefix = frames[snapshot_at]
    body = prefix + signature(
        sodium, context(b"coven/prefix-signature/v1", path, prefix), 0x33)
    for index, frame_ in enumerate(frames[snapshot_at + 1:]):
        body += sealed_chunk(sodium, encryption_key(17), path, prefix, 0, index, frame_,
                             bytes([0x60 + index]) * 24)
    snapshot = signed(sodium, path, body)

    # A second audience has its own coverage and the same active app schema.
    path = STORE_TEXT + b"snapshots/02020202-0202-0202-0202-020202020202/1/1"
    prefix = bytes([34, 0, 1]) + circle_audience(CIRCLE) + bytes([3]) * 16 + u64(5) + u64(8) + b"\x00"
    plaintext = frame(5, snapshot_id(circle_audience(CIRCLE), 1, 1) + u32(2) + u64(0) * 11 + u64(2) + u64(0))
    plaintext += last_claim(1, 7, bytes([0x71]) * 32) + last_claim(2, 1, bytes([0x21]) * 32) + frame(7, b"")
    body = prefix + signature(sodium, context(b"coven/prefix-signature/v1", path, prefix), 0x33)
    body += sealed_chunk(sodium, encryption_key(18), path, prefix, 0, 0, plaintext, bytes([0x69]) * 24)
    circle_snapshot = signed(sodium, path, body)

    # The pairing's request is sealed with the pairing secret's key.
    pairing_object = single_chunk(
        sodium, 36, b"", derive(bytes([0x67]) * 32, b"coven/join-request/v1"),
        PAIRING_PATH, pairing_request(sodium), 0x53, 0x34)
    # The request is sealed with the invite secret's key and signed by the pair it requests.
    join_object = single_chunk(
        sodium, 36, b"", derive(bytes([0x66]) * 32, b"coven/join-request/v1"),
        STORE_TEXT + b"join-requests/1/55555555-5555-5555-5555-555555555555",
        join_request(sodium), 0x52, 0x34)

    store_key, circle_key = copies(sodium)
    # The floor carries original copies and announcement bytes, each at its old path.
    announcement = bounded_slot(sodium, 10, 3, frame(15,
        store_audience() + u64(9) + u32(2) + b"\x01" + u32(2)
        + snapshot_file(1, 1, 0, 9, bytes([1]) * 16, snapshot, listed_rows(frames[snapshot_at + 1])) + b"\x00"), claim=9)
    circle_announcement = bounded_slot(sodium, 9, 3, frame(15,
        circle_audience(CIRCLE) + u64(8) + u32(0) + b"\x00"
        + collection([
            # Another device's whole file, which no fixture has.
            snapshot_file(2, 1, 0, 5, bytes([3]) * 16, b"whole", 1),
            snapshot_file(1, 1, 5, 8, bytes([3]) * 16, circle_snapshot, 0)])), claim=8)
    path = STORE_TEXT + b"floors/1/3"
    prefix = bytes([39, 0, 1]) + bytes([1]) * 16 + u64(6)
    prefix += collection([u64(2) + text(store_key), u64(8) + text(circle_key)])
    plaintext = frame(12, u64(1) + u64(11) + u64(6) + collection([u64(10), u64(9)]))
    plaintext += frame(6, u64(10) + text(announcement)) + frame(6, u64(9) + text(circle_announcement)) + frame(7, b"")
    body = prefix
    for index, start in enumerate(range(0, len(plaintext), 65536)):
        body += sealed_chunk(sodium, encryption_key(17), path, prefix, 0, index,
                             plaintext[start:start + 65536], bytes([0x70 + index]) * 24)
    floor = signed(sodium, path, body)
    # The pointer at the floor's own path names that body by writer, number and digest.
    path = STORE_TEXT + b"floor"
    prefix = bytes([42, 0, 1]) + bytes([1]) * 16 + u64(6) + u64(1) + u64(3) + hashlib.sha256(floor).digest()
    pointer = signed(sodium, path, prefix + sealed_chunk(
        sodium, encryption_key(17), path, prefix, 0, 0, frame(19, u64(1) + u64(11)), bytes([0x72]) * 24))
    # Refused and reset-ignored parts still carry the device's included claim.
    claim_snapshots = []
    for number, stored in [(8, refused_slot), (9, reset_ignored_slot)]:
        counts = [0] * 13
        counts[11] = 2
        body = frame(5, snapshot_id(store_audience(), 1, number) + u32(2) + b"".join(u64(n) for n in counts))
        body += last_claim(1, number, hashlib.sha256(stored).digest()) + last_claim(2, 1, bytes([0x21]) * 32) + frame(7, b"")
        claim_snapshots.append(body)
    (out / "snapshot-claims.hex").write_text("".join(body.hex() + "\n" for body in claim_snapshots))
    # Each case retains an actual slot digest after its slot is below the floor.
    # The four cases stop at different coverage and therefore have different last claims.
    settlements = []
    for slot, claim, stored in [(1, 1, entry_object), (2, 2, store_key),
                                (6, 5, writes_slot), (9, 8, circle_announcement)]:
        prefix = bytes([34, 0, 1]) + store_audience() + bytes([1]) * 16 + u64(0) + u64(slot) + b"\x00"
        header = frame(5, snapshot_id(store_audience(), 1, slot) + u32(2) + u64(0) * 11 + u64(1) + u64(0))
        body = header + last_claim(1, claim, hashlib.sha256(stored).digest()) + frame(7, b"")
        settlements.append(prefix + body)
    (out / "snapshot-settlement-claims.hex").write_text("".join(body.hex() + "\n" for body in settlements))
    for name, data in [
        ("sealed-write.hex", write),
        ("sealed-migration-write.hex", migration),
        ("sealed-circle-snapshot.hex", circle_snapshot),
        ("sealed-announcement.hex", announcement),
        ("sealed-circle-announcement.hex", circle_announcement),
        ("sealed-creation.hex", entry_object),
        ("sealed-snapshot.hex", snapshot),
        ("sealed-writes-slot.hex", writes_slot),
        ("sealed-refused-writes-slot.hex", refused_slot),
        ("sealed-reset-ignored-writes-slot.hex", reset_ignored_slot),
        ("sealed-floor.hex", floor),
        ("sealed-floor-pointer.hex", pointer),
        ("sealed-join-request.hex", join_object),
        ("sealed-store-key.hex", store_key),
        ("sealed-circle-key.hex", circle_key),
        ("sealed-admission.hex", admission(sodium)),
        ("own-copy.hex", recovered_circle_copy(sodium)),
        ("restore-code.hex", restore_code()),
        ("invite-code.hex", invite_code()),
        ("sealed-pairing-request.hex", pairing_object),
        ("handover.hex", handover(sodium)),
        ("invite-end.hex", invite_end()),
        ("device-gone.hex", device_gone()),
        ("keychain-restore-code.hex", keychain_restore_code()),
        ("file.hex", file_object(sodium)),
    ]:
        (out / name).write_text(data.hex() + "\n")
    (out / "pairing-code.hex").write_text("".join(code.hex() + "\n" for code in pairing_codes()))
    (out / "file-reference.txt").write_text(file_reference())
    (out / "confirmation-numbers.txt").write_text(confirmation_numbers(sodium))
    (out / "codes.txt").write_text(
        code_text("CVR1-", restore_code()) + "\n" + code_text("CVI1-", invite_code()) + "\n"
        + code_text("CVP1-", pairing_codes()[0]) + "\n")


if __name__ == "__main__":
    main()
