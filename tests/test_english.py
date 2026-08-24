from scripts.periop_pipeline.english import (
    _has_han,
    _parse_translation_response,
    _translate_cell,
    _valid_translation,
)


def test_translation_validation_preserves_numbers():
    assert _valid_translation("舒芬太尼25ug", "Sufentanil 25ug")
    assert not _valid_translation("舒芬太尼25ug", "Sufentanil 20ug")
    assert not _valid_translation("舒芬太尼25ug", "舒芬太尼 25ug")
    assert _valid_translation("万u", "10,000 U")
    assert _valid_translation("勃脉力+1.0g氯化钾", "Plasma-Lyte + 1.0g potassium chloride")
    assert _valid_translation(
        "0.9NS100ml+\u4e4c\u53f8\u4ed6\u4e0120\u4e07u",
        "0.9% NS 100 ml + Ulinastatin 200,000 U",
    )
    assert _valid_translation(
        "0.9NS 100m1+\u4e4c\u53f8\u4ed6\u4e01120\u4e07u",
        "0.9% NS 100 ml + Ulinastatin 1,200,000 U",
    )
    assert _valid_translation(
        "\u5de6\u80ba\u4e0a\u53f6\u817a\u764c\u5e76\u7eb5\u9694\u6dcb\u5df4\u7ed3\u8f6c\u79fb\uff08T2N2MO IIIa\u671f\uff09",
        "Left upper lobe adenocarcinoma with mediastinal lymph node metastasis (T2N2M0, stage IIIA)",
    )


def test_nested_json_translation():
    translated = _translate_cell('{"drug":"瑞芬太尼","dose":"25ug"}'.replace('\u001d', ''), {"瑞芬太尼": "Remifentanil"})
    assert translated == '{"dose":"25ug","drug":"Remifentanil"}'
    assert not _has_han(translated)


def test_single_translation_without_repeated_id_is_supported():
    assert _parse_translation_response('{"english":"Circulating nurse"}', {"t0000"}) == {
        "t0000": "Circulating nurse"
    }


def test_identifier_keyed_translation_object_is_supported():
    assert _parse_translation_response('{"t0000":"Male"}', {"t0000"}) == {"t0000": "Male"}


def test_nested_translation_response_is_supported():
    content = '{"results":[{"id":"t0000","translation":{"text":"Male"}}]}'
    assert _parse_translation_response(content, {"t0000"}) == {"t0000": "Male"}
