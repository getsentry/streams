import json
from typing import Self

from sentry_streams.pipeline.function_template import Accumulator, GroupBy
from sentry_streams.pipeline.message import Message


def _parse_word(value: str | bytes) -> str:
    word = json.loads(value).get("word", "null_word")
    if not isinstance(word, str):
        raise TypeError(f"word must be a string, got {type(word).__name__}")
    return word


class EventsPipelineMapFunction:
    """
    Sample user-defined functions to
    plug into pipeline. Group together
    functions that are related (e.g.
    part of the same pipeline) into
    classes like this one.
    """

    @staticmethod
    def dumb_map(value: str) -> str:
        return "hello." + _parse_word(value)

    @staticmethod
    def simple_map(value: str) -> tuple[str, int]:
        return (_parse_word(value), 1)

    @staticmethod
    def str_convert(value: tuple[str, int]) -> str:
        word, count = value

        return f"{word} {count}"


class EventsPipelineFilterFunctions:
    @staticmethod
    def simple_filter(value: str) -> bool:
        d = json.loads(value)
        return True if "name" in d else False


class GroupByWord(GroupBy):

    def get_group_by_key(self, payload: tuple[str, int]) -> str:
        return payload[0]


def simple_filter(value: Message[bytes]) -> bool:
    d = json.loads(value.payload)
    return True if "name" in d else False


def simple_map(value: Message[bytes]) -> tuple[str, int]:
    return (_parse_word(value.payload), 1)


class WordCounter(Accumulator[Message[tuple[str, int]], str]):

    def __init__(self) -> None:
        self.tup = ("", 0)

    def add(self, value: Message[tuple[str, int]]) -> Self:
        self.tup = (value.payload[0], self.tup[1] + value.payload[1])

        return self

    def get_value(self) -> str:
        return f"{self.tup[0]} {self.tup[1]}"

    def merge(self, other: Self) -> Self:
        first = self.tup[0] + other.tup[0]
        second = self.tup[1] + other.tup[1]

        self.tup = (first, second)

        return self
