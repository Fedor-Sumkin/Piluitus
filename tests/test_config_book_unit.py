from config import PAPER_BOOK_SIZE_UNIT_EVIDENCE_DEFAULT, resolve_paper_book_size_unit


def test_confirmed_finam_support_is_the_default_book_unit_evidence():
    assert PAPER_BOOK_SIZE_UNIT_EVIDENCE_DEFAULT == "FINAM_SUPPORT"
    assert resolve_paper_book_size_unit("lots", PAPER_BOOK_SIZE_UNIT_EVIDENCE_DEFAULT) == "lots"


def test_book_depth_unit_stays_unknown_without_explicit_evidence():
    assert resolve_paper_book_size_unit("shares", "") == "unknown"
    assert resolve_paper_book_size_unit("lots", None) == "unknown"


def test_book_depth_unit_accepts_only_allowlisted_evidence_sources():
    assert resolve_paper_book_size_unit("shares", "FINAM_SUPPORT") == "unknown"
    assert resolve_paper_book_size_unit("lots", "FINAM_SUPPORT") == "lots"
    assert resolve_paper_book_size_unit("unknown", "FINAM_SUPPORT") == "lots"
    assert resolve_paper_book_size_unit("lots", "DISABLED") == "unknown"
    assert resolve_paper_book_size_unit("lots", "finam_support") == "lots"
    assert resolve_paper_book_size_unit("lots", "BROKER_EXPORT") == "lots"
    assert resolve_paper_book_size_unit("shares", "CONTROLLED_RECONCILIATION") == "shares"


def test_book_depth_unit_rejects_unknown_units_and_arbitrary_evidence():
    assert resolve_paper_book_size_unit("contracts", "FINAM_SUPPORT") == "unknown"
    assert resolve_paper_book_size_unit("shares", "operator_guess") == "unknown"
