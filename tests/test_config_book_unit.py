from config import PAPER_BOOK_SIZE_UNIT_EVIDENCE_DEFAULT, resolve_paper_book_size_unit


def test_book_depth_unit_default_is_unknown_without_reconciliation():
    assert PAPER_BOOK_SIZE_UNIT_EVIDENCE_DEFAULT == "UNKNOWN"
    assert resolve_paper_book_size_unit("lots", PAPER_BOOK_SIZE_UNIT_EVIDENCE_DEFAULT) == "unknown"
    assert resolve_paper_book_size_unit("unknown", PAPER_BOOK_SIZE_UNIT_EVIDENCE_DEFAULT) == "unknown"


def test_book_depth_unit_accepts_only_explicit_controlled_reconciliation():
    assert resolve_paper_book_size_unit("lots", "CONTROLLED_RECONCILIATION") == "lots"
    assert resolve_paper_book_size_unit("LOTS", "controlled_reconciliation") == "lots"
    assert resolve_paper_book_size_unit("unknown", "CONTROLLED_RECONCILIATION") == "unknown"
    assert resolve_paper_book_size_unit("auto", "CONTROLLED_RECONCILIATION") == "unknown"


def test_finam_support_is_not_sufficient_evidence_of_feed_quantity_units():
    assert resolve_paper_book_size_unit("lots", "FINAM_SUPPORT") == "unknown"
    assert resolve_paper_book_size_unit("unknown", "FINAM_SUPPORT") == "unknown"
    assert resolve_paper_book_size_unit("lots", "BROKER_EXPORT") == "unknown"
    assert resolve_paper_book_size_unit("shares", "CONTROLLED_RECONCILIATION") == "unknown"


def test_book_depth_unit_rejects_unknown_units_and_arbitrary_evidence():
    assert resolve_paper_book_size_unit("contracts", "FINAM_SUPPORT") == "unknown"
    assert resolve_paper_book_size_unit("shares", "operator_guess") == "unknown"
    assert resolve_paper_book_size_unit("lots", "DISABLED") == "unknown"
