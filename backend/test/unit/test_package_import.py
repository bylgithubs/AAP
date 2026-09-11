import sys


def test_import_aap_does_not_eagerly_import_knowledge(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    monkeypatch.delitem(sys.modules, "aap", raising=False)
    monkeypatch.delitem(sys.modules, "aap.knowledge", raising=False)

    import aap

    assert aap.get_version() == aap.__version__
    assert "aap.knowledge" not in sys.modules
