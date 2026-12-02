import json

from ai_worker.models import JobResult
from ai_worker.sinks import FileSink, build_sink
from conftest import FakeJS, make_settings


def result(output="x") -> JobResult:
    return JobResult(job_id="j1", output=output, attempt=1, llm_attempts=1, duration_ms=5, worker_id="w")


async def test_file_sink_atomic_and_idempotent(tmp_path):
    sink = FileSink(tmp_path / "out")
    await sink.deliver(result("satu"))
    await sink.deliver(result("dua"))
    files = sorted(p.name for p in (tmp_path / "out").iterdir())
    assert files == ["j1.json"]  # tidak ada file .tmp tertinggal
    assert json.loads((tmp_path / "out" / "j1.json").read_text())["output"] == "dua"


async def test_build_sink_modes(tmp_path):
    js = FakeJS()
    await build_sink(make_settings(output_mode="nats", output_dir=str(tmp_path)), js).deliver(result())
    assert len(js.published) == 1 and not list(tmp_path.iterdir())

    js2 = FakeJS()
    await build_sink(make_settings(output_mode="file", output_dir=str(tmp_path)), js2).deliver(result())
    assert not js2.published and (tmp_path / "j1.json").exists()
