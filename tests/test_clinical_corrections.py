from datetime import datetime

import pytest

from scripts.periop_pipeline.clinical_corrections import (
    _administration_status,
    _convert_mass,
    _effective_public_time,
    _extract_drugs,
    _is_dlt,
    _is_actual_extubation_event,
    _is_intraoperative_local_anesthetic_administration,
    _is_venous_double_lumen,
    _ordered_interval,
    _parse_concentration,
    _parse_rate,
    _post_extubation_pacu_interval,
    _procedure_rule_olv_duration,
    _procedure_mentions_nerve_block,
    _reversal_combinations,
)


def test_standby_semantics_override_structured_dose():
    status = _administration_status(
        name="(Standby) atropine 0.5 mg, epinephrine 1 mg, phenylephrine 10 mg",
        status=None, note=None, roles=["primary_chart"], dose=1.0, rate=None,
        start="10:00", end=None, inline_dose=1.0,
    )
    assert status == "not_administered_standby"


def test_chart_name_without_action_is_uncertain_and_medication_screen_is_administered():
    uncertain = _administration_status(
        name="sugammadex", status=None, note=None, roles=["primary_chart"],
        dose=None, rate=None, start=None, end=None, inline_dose=None,
    )
    administered = _administration_status(
        name="sufentanil", status=None, note=None, roles=["medication_record"],
        dose=None, rate=None, start=None, end=None, inline_dose=None,
    )
    assert uncertain == "uncertain"
    assert administered == "administered"


def test_drug_specific_mass_conversion_and_volume_exclusion():
    assert _convert_mass(0.15, "mg", "ug") == pytest.approx(150.0)
    assert _convert_mass(200, "ug", "mg") == pytest.approx(0.2)
    assert _convert_mass(10, "mL", "ug") is None


def test_strict_infusion_components():
    assert _parse_rate(12, "mL/h", "ug") == (12.0, "ml/h")
    assert _parse_rate(2, "ug/min", "ug") == (2.0, "ug/min")
    assert _parse_concentration(20, "ug/mL", "ug") == pytest.approx(20.0)
    assert _parse_concentration(20, "mL", "ug") is None


def test_venous_double_lumen_is_not_airway_dlt():
    venous = "right internal jugular double-lumen central venous catheter insertion"
    airway = "video laryngoscope double-lumen endotracheal intubation"
    assert _is_venous_double_lumen(venous)
    assert not _is_dlt(venous)
    assert _is_dlt(airway)


def test_procedure_specific_olv_duration_rules():
    duration, method, problem = _procedure_rule_olv_duration(
        320, procedure_category="esophageal_procedure", has_dlt=False,
    )
    assert duration == pytest.approx(70.0)
    assert method == "estimated_esophageal_fixed_70min"
    assert problem is None

    duration, method, problem = _procedure_rule_olv_duration(
        150, procedure_category="mediastinal_procedure", has_dlt=False,
    )
    assert duration == pytest.approx(110.0)
    assert method == "estimated_mediastinal_procedure_duration_minus_40min"
    assert problem is None

    duration, method, problem = _procedure_rule_olv_duration(
        150, procedure_category="lung_resection", has_dlt=True,
    )
    assert duration == pytest.approx(140.0)
    assert method == "estimated_dlt_procedure_duration_minus_10min"
    assert problem is None


def test_procedure_specific_olv_duration_invalid_inputs_require_review():
    duration, method, problem = _procedure_rule_olv_duration(
        None, procedure_category="mediastinal_procedure", has_dlt=False,
    )
    assert duration is None
    assert method == "manual_review_required"
    assert problem == "missing_procedure_duration_for_mediastinal_rule"

    duration, method, problem = _procedure_rule_olv_duration(
        40, procedure_category="mediastinal_procedure", has_dlt=False,
    )
    assert duration is None
    assert method == "manual_review_required"
    assert problem == "invalid_mediastinal_procedure_duration_for_olv_rule"


def test_cross_midnight_interval_and_reviewed_time_alignment():
    left, right, minutes = _ordered_interval("23:50", "00:20", "2024-01-01")
    assert left == datetime(2024, 1, 1, 23, 50)
    assert right == datetime(2024, 1, 2, 0, 20)
    assert minutes == pytest.approx(30.0)
    assert _effective_public_time("2024-01-01T23:30:00", "00:10") == "2024-01-02T00:10:00"


def test_neostigmine_requires_atropine_with_shared_evidence_or_ten_minutes():
    base = {
        "encounter_id": "E1", "administration_status": "administered",
        "encounter_date": "2024-01-01", "evidence_ids": [],
    }
    neo = {**base, "canonical_administration_id": "N1", "generic_name": "neostigmine", "start_time": "10:00"}
    atr = {**base, "canonical_administration_id": "A1", "generic_name": "atropine", "start_time": "10:09"}
    confirmed, standalone = _reversal_combinations([neo, atr])
    assert confirmed == {"E1"}
    assert standalone == set()

    atr_late = {**atr, "start_time": "10:11"}
    confirmed, standalone = _reversal_combinations([neo, atr_late])
    assert confirmed == set()
    assert standalone == {"N1"}


def test_postoperative_nerve_block_procedure_name_rule():
    assert _procedure_mentions_nerve_block("Intercostal nerve block therapy")
    assert _procedure_mentions_nerve_block("Ultrasound-guided paravertebral nerve blockade")
    assert not _procedure_mentions_nerve_block("Bronchial blocker placement")
    assert not _procedure_mentions_nerve_block("Neuromuscular block reversal")


def test_postoperative_nerve_block_local_anesthetic_requires_actual_intraoperative_use():
    base = {
        "medication_class": "local_anesthetic",
        "administration_status": "administered",
        "administration_phase": "intraoperative",
    }
    assert _is_intraoperative_local_anesthetic_administration(base)
    assert not _is_intraoperative_local_anesthetic_administration({
        **base, "administration_status": "not_administered_standby",
    })
    assert not _is_intraoperative_local_anesthetic_administration({
        **base, "administration_phase": "pacu",
    })


def test_liposomal_bupivacaine_is_deterministically_local_anesthetic():
    drugs = _extract_drugs("Liposomal bupivacaine 133 mg + bupivacaine hydrochloride 25 mg")
    assert any(
        item["generic"] == "bupivacaine" and item["class"] == "local_anesthetic"
        for item in drugs
    )


def test_actual_extubation_excludes_orders_and_plans():
    assert _is_actual_extubation_event("extubation")
    assert _is_actual_extubation_event("endotracheal tube removed")
    assert not _is_actual_extubation_event("Order extubation")
    assert not _is_actual_extubation_event("planned extubation")


def test_post_extubation_pacu_stay_is_discharge_minus_explicit_extubation():
    value, quality = _post_extubation_pacu_interval(
        "2024-01-01 11:00:00", "2024-01-01 12:30:00", "2024-01-01",
    )
    assert value == pytest.approx(90.0)
    assert quality == "explicit_extubation_to_pacu_discharge"

    value, quality = _post_extubation_pacu_interval("23:30", "00:30", "2024-01-01")
    assert value == pytest.approx(60.0)
    assert quality == "explicit_extubation_to_pacu_discharge"

    value, quality = _post_extubation_pacu_interval(
        "2024-01-01 12:30:00", "2024-01-01 12:00:00", "2024-01-01",
    )
    assert value is None
    assert quality == "invalid_temporal_order"
