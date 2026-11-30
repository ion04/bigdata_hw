import io
import fastavro

raw_schema = {
    'type': 'record',
    'name': 'post_msg',
    'fields': [
        {'name': 'date', 'type': 'double'},
        {'name': 'chat_id', 'type': 'long'},
        {'name': 'message_id', 'type': 'long'},
        {'name': 'username', 'type': ['null', 'string'], 'default': 'Интерфакс'},
        {'name': 'text', 'type': ['null', 'string'], 'default': None}
    ] 
}

sсhema = fastavro.parse_schema(raw_schema)

def serialize_avro(data: dict) -> bytes: 
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, sсhema, data)
    return buf.getvalue()

def deserialize_avro(data: bytes) -> dict:
    if data is None:
        return None
    buf = io.BytesIO(data)
    return fastavro.schemaless_reader(buf, sсhema)