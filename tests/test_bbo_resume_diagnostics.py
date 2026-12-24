import pytest

from strategy.bbo_resume_diagnostics import classify_bbo_resume_reason


@pytest.mark.parametrize(
    ("reason", "expected"),
    [
        ("Нет состояния котировок", "quote_missing"),
        ("Состояния стакана недоступны", "quote_missing"),
        ("Стакан не подтверждён", "book_unconfirmed"),
        ("Стакан не подтвержден", "book_unconfirmed"),
        ("Нет целостного стакана", "book_unconfirmed"),
        ("BBO непротиворечивость нарушена", "invalid_bbo"),
        ("Нет двухсторонней котировки", "invalid_bbo"),
        ("ORDER_BOOK устарело", "book_stale"),
        ("Нет свежего подтверждения стакана", "confirmation_stale"),
        ("Непредвиденная ошибка", "other_book_failure"),
    ],
)
def test_classifies_bbo_resume_reasons(reason, expected):
    assert classify_bbo_resume_reason(reason) == expected


@pytest.mark.parametrize("reason", [None, "", "   "])
def test_empty_reason_uses_fallback_bucket(reason):
    assert classify_bbo_resume_reason(reason) == "other_book_failure"
