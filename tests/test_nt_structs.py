from nt_mcp_server.nt_types import to_jsonable


def test_buffer_marker():
    for data in (b"abc", bytearray(b"abc"), memoryview(b"abc")):
        assert to_jsonable(data) == {
            "type_str": "raw", "byte_length": 3, "reason": "unsupported_type"
        }


def test_nested_array_and_late_schema():
    from nt_mcp_server.nt_structs import decode

    schemas = {"Path": "Point points[2]; bool enabled;"}
    data = bytes([1, 2, 1, 3, 4, 0])
    assert decode("struct:Path[]", data, schemas.get)["reason"] == "missing_schema"
    schemas["Point"] = "uint8 x"
    assert decode("struct:Path[]", data, schemas.get) == [
        {"points": [{"x": 1}, {"x": 2}], "enabled": True},
        {"points": [{"x": 3}, {"x": 4}], "enabled": False},
    ]
    assert decode("struct:Path[]", data[:-1], schemas.get)["reason"] == "invalid_payload"
    schemas["Point"] = "Path loop"
    assert decode("struct:Path", data, schemas.get)["reason"] == "invalid_schema"


def test_packed_fields_and_utf8():
    from nt_mcp_server.nt_structs import decode

    schema = "enum {A=1,B=2} uint8 mode:2; bool active:1; char name[3]"
    assert decode("struct:S", b"\x06hi\0", lambda _: schema) == {
        "mode": 2, "active": True, "name": "hi"
    }
