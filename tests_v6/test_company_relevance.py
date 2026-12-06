import pytest
from fintel_v6.common.news import relevant, search_phrase

ALIASES = ['ARVIND', 'Arvind Limited']

@pytest.mark.parametrize('headline', [
    "Salman Khan eyes Eid release; Nayanthara, Arvind Swamy join cast",
    "Arvind Menon bids to become AIFF president",
    "Arvind SmartSpaces Share Price Target",
    "Arvind Kejriwal presents solution to inflation",
    "Arvind Lal Net Worth",
])
def test_reject_wrong_entity(headline):
    assert not relevant(headline, ALIASES)

@pytest.mark.parametrize('headline', [
    "Rasik Chauhan appointed Chief Operating Officer at Arvind Limited",
    "Arvind share price rises",
    "NSE: ARVIND quarterly update",
])
def test_company_evidence(headline):
    assert relevant(headline, ALIASES)

def test_ambiguous_search():
    assert search_phrase('Arvind Limited', 'ARVIND') == '"Arvind Limited" when:7d'
