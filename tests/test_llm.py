from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

from scripts.periop_pipeline.llm import (
    DeepSeekStructurer,
    sanitize_unknown_evidence_ids,
    structure_encounters,
)


class FakeCompletions:
    def __init__(self):
        self.calls = []
        self.inflight = 0
        self.max_inflight = 0

    async def create(self, **kwargs):
        self.calls.append(kwargs)
        self.inflight += 1
        self.max_inflight = max(self.max_inflight, self.inflight)
        try:
            await asyncio.sleep(0.002)
            material = json.loads(kwargs["messages"][-1]["content"].split("\n", 1)[1])
            encounter_id = material["encounter_id"]
            payload = {
                "schema_version": "2.1",
                "encounter_id": encounter_id,
                "records": [{
                    "table_name": "encounters",
                    "record_id": encounter_id,
                    "values": {"asa_class": "II"},
                    "evidence_ids": ["ev-1"],
                    "confidence": 0.9,
                    "resolution": "selected",
                }],
                "quality_issues": [],
            }
            return SimpleNamespace(
                choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(payload)))],
                usage=SimpleNamespace(model_dump=lambda: {"total_tokens": 10}),
            )
        finally:
            self.inflight -= 1


class FakeClient:
    def __init__(self):
        self.completions = FakeCompletions()
        self.chat = SimpleNamespace(completions=self.completions)


def _packet(index: int):
    return {
        "encounter_id": f"enc-{index}",
        "ocr_blocks": [{"evidence_id": "ev-1", "text": "ASA II"}],
    }


def test_three_roles_and_reasoning_modes(tmp_path):
    async def run():
        client = FakeClient()
        structurer = DeepSeekStructurer(client=client, cache_dir=tmp_path / "cache")
        result = await structurer.structure_encounter(_packet(1))
        assert len(client.completions.calls) == 3
        assert result["final"]["records"][0]["values"]["asa_class"] == "II"
        judge_calls = [call for call in client.completions.calls if call.get("reasoning_effort") == "high"]
        assert len(judge_calls) == 1
        assert judge_calls[0]["extra_body"] == {"thinking": {"type": "enabled"}}
        assert all("鍙" not in message["content"] for call in client.completions.calls for message in call["messages"])
    asyncio.run(run())


def test_global_request_concurrency_is_capped_at_15(tmp_path):
    async def run():
        client = FakeClient()
        results = await structure_encounters(
            [_packet(index) for index in range(20)],
            client=client,
            cache_dir=tmp_path / "cache",
            concurrency=15,
        )
        assert len(results) == 20
        assert client.completions.max_inflight <= 15
        assert client.completions.max_inflight == 15
    asyncio.run(run())


def test_unknown_evidence_values_are_discarded_with_quality_issue():
    output = {
        "schema_version": "2.1",
        "encounter_id": "enc-1",
        "records": [
            {
                "table_name": "encounters",
                "record_id": "enc-1",
                "values": {"grounded": "yes", "invented": "no"},
                "evidence_ids": ["ev-1"],
                "confidence": 0.9,
                "resolution": "selected",
                "field_evidence": {"invented": ["candidate_encounter"]},
            },
            {
                "table_name": "diagnoses",
                "record_id": "dx-1",
                "values": {"diagnosis": "unsupported"},
                "evidence_ids": ["made-up-id"],
                "confidence": 0.8,
                "resolution": "selected",
            },
        ],
        "quality_issues": [],
    }

    cleaned = sanitize_unknown_evidence_ids(output, {"ev-1"})

    assert cleaned["records"][0]["values"] == {"grounded": "yes"}
    assert len(cleaned["records"]) == 1
    assert len(cleaned["quality_issues"]) == 2
    assert all(
        issue["issue_type"] == "discarded_unknown_evidence_reference"
        for issue in cleaned["quality_issues"]
    )
