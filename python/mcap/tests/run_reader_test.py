import json
import sys
from typing import Any, Dict, List, Set, Tuple, Union

from mcap.reader import SeekingReader
from mcap.records import MessageIndex
from mcap.serialization import stringify_record
from mcap.stream_reader import StreamReader


def main():
    error = None
    if sys.argv[2] == "streamed":
        reader = StreamReader(open(sys.argv[1], "rb"))
        records = []
        try:
            for record in reader.records:
                if not isinstance(record, MessageIndex):
                    records.append(stringify_record(record))
        except Exception as e:
            error = e
        print(json.dumps({"records": records}, indent=2))
    else:
        reader = SeekingReader(open(sys.argv[1], "rb"))
        result: Dict[str, List[Dict[str, Union[str, List[Tuple[str, Any]]]]]] = {
            "schemas": [],
            "channels": [],
            "messages": [],
            "statistics": [],
        }
        known_schemas: Set[int] = set()
        known_channels: Set[int] = set()
        try:
            for schema, channel, message in reader.iter_messages():
                if schema is not None and schema.id not in known_schemas:
                    result["schemas"].append(stringify_record(schema))
                    known_schemas.add(schema.id)

                if channel.id not in known_channels:
                    result["channels"].append(stringify_record(channel))
                    known_channels.add(channel.id)

                result["messages"].append(stringify_record(message))
        except Exception as e:
            error = e

        summary = reader.get_summary()
        if summary is not None and summary.statistics is not None:
            result["statistics"].append(stringify_record(summary.statistics))

        print(json.dumps(result, indent=2))

    # The output has what was read before the error.
    if error is not None:
        raise error


if __name__ == "__main__":
    main()
