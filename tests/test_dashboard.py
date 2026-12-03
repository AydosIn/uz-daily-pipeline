"""The dashboard spec: valid SQL files, a sensible layout, filters wired correctly."""

import re

from dashboard.setup import build_card, build_dashcards
from dashboard.spec import GRID_WIDTH, QUESTIONS, TEXT_POSITION

FIELD_IDS = {("fct_exchange_rate_daily", "date_day"): 101, ("fct_weather_daily", "date_day"): 202}


def test_dashboard_reads_only_marts():
    # marts is the contract with consumers; staging and raw may change shape.
    # (The Metabase role cannot read anything else anyway.)
    for question in QUESTIONS:
        schemas = re.findall(r"\b(?:from|join)\s+(\w+)\.\w+", question.sql, flags=re.IGNORECASE)
        assert schemas, question.name
        assert set(schemas) == {"marts"}, question.name


def test_filter_tag_matches_period_field():
    for question in QUESTIONS:
        uses_tag = "{{period}}" in question.sql
        assert uses_tag == (question.period_field is not None), question.name
        # A tag inside a comment would be substituted there too (and break the query).
        for line in question.sql.splitlines():
            assert not (line.strip().startswith("--") and "{{" in line), question.name


def test_card_has_a_field_filter_on_the_right_column():
    rates = next(q for q in QUESTIONS if q.sql_file == "usd_eur.sql")

    card = build_card(rates, database_id=2, collection_id=5, field_ids=FIELD_IDS)

    tag = card["dataset_query"]["native"]["template-tags"]["period"]
    assert tag["type"] == "dimension"
    assert tag["dimension"] == ["field", 101, None]
    assert card["dataset_query"]["database"] == 2
    assert card["collection_id"] == 5


def test_card_ids_are_stable_across_reruns():
    rates = next(q for q in QUESTIONS if q.period_field)
    first = build_card(rates, 2, 5, FIELD_IDS)["dataset_query"]["native"]["template-tags"]["period"]["id"]
    second = build_card(rates, 2, 5, FIELD_IDS)["dataset_query"]["native"]["template-tags"]["period"]["id"]

    assert first == second


def test_cards_fit_the_grid_and_do_not_overlap():
    boxes = [TEXT_POSITION] + [q.position for q in QUESTIONS]
    cells = set()
    for col, row, width, height in boxes:
        assert col + width <= GRID_WIDTH
        box = {(c, r) for c in range(col, col + width) for r in range(row, row + height)}
        assert not cells & box
        cells |= box


def test_only_filtered_cards_follow_the_period_filter():
    card_ids = {q.name: i for i, q in enumerate(QUESTIONS, start=10)}

    dashcards = build_dashcards(card_ids)

    assert dashcards[0]["card_id"] is None  # the text card
    for dashcard in dashcards[1:]:
        question = next(q for q in QUESTIONS if card_ids[q.name] == dashcard["card_id"])
        assert bool(dashcard["parameter_mappings"]) == (question.period_field is not None)
    assert len({d["id"] for d in dashcards}) == len(dashcards)
    assert all(d["id"] < 0 for d in dashcards)  # negative = "create new"
