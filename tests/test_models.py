import pytest

from ai_worker.errors import InvalidJobError
from ai_worker.models import parse_job


def parse(raw: bytes | str, cap: int = 100, max_bytes: int = 10_000):
    data = raw.encode() if isinstance(raw, str) else raw
    return parse_job(data, max_bytes=max_bytes, max_tokens_cap=cap)


def test_prompt_job_builds_messages():
    j = parse('{"job_id":"a1","prompt":"hai","system_prompt":"singkat","params":{"max_tokens":50}}')
    assert j.chat_messages() == [{"role": "system", "content": "singkat"}, {"role": "user", "content": "hai"}]
    assert j.schema_version == 1


def test_messages_job():
    j = parse('{"job_id":"a1","messages":[{"role":"user","content":"x"}]}')
    assert j.chat_messages() == [{"role": "user", "content": "x"}]


@pytest.mark.parametrize("raw", [
    "not json",
    '{"prompt":"x"}',                                          # job_id hilang
    '{"job_id":"../etc","prompt":"x"}',                        # job_id tidak aman
    '{"job_id":"a","prompt":"x","messages":[{"role":"user","content":"y"}]}',  # dua input
    '{"job_id":"a"}',                                          # tanpa input
    '{"job_id":"a","prompt":"x","params":{"max_tokens":101}}', # melebihi cap
    '{"job_id":"a","prompt":"x","params":{"grammar":"..."}}',  # param tak dikenal
    '{"job_id":"a","prompt":"x","params":{"temperature":5}}',
    '{"job_id":"a","prompt":"x","schema_version":3}',
])
def test_invalid_jobs(raw):
    with pytest.raises(InvalidJobError):
        parse(raw)


def test_payload_size_limit():
    with pytest.raises(InvalidJobError, match="melebihi batas"):
        parse('{"job_id":"a","prompt":"' + "x" * 2000 + '"}', max_bytes=1024)
