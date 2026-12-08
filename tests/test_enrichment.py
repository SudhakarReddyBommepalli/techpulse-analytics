from techpulse.silver.enrichment import ALIASES, company_key

def test_aliases_are_explicit_and_unambiguous():
    assert ALIASES["AWS"] == "Amazon Web Services"
    assert ALIASES["DeepMind"] == "Google DeepMind"
    assert company_key("OpenAI") == "CMP-openai"
    assert "Cohere" not in ALIASES

def test_size_boundaries():
    size=lambda n: "Small" if n<10000 else "Medium" if n<=30000 else "Large"
    assert [size(n) for n in (9999,10000,30000,30001)] == ["Small","Medium","Medium","Large"]

