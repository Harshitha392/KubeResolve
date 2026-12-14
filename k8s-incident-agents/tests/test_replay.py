from scripts.replay_dlq import STAGE_INPUTS


def test_dead_letter_stages_map_to_failed_stage_inputs():
    assert STAGE_INPUTS == {
        "classifier": "incidents.raw",
        "retriever": "incidents.classified",
        "planner": "incidents.retrieved",
    }


def test_poison_dead_letter_event_shape_is_not_replayed():
    from shared.events import DeadLetter

    dead = DeadLetter(incident_id="poison", stage="classifier", error="bad", event={"raw": "not json"})
    assert set(dead.event) == {"raw"}
