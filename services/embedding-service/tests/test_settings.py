import pytest

from embedding_service.settings import Settings


def test_rejects_unpinned_model_revision(monkeypatch):
    monkeypatch.setenv("EMBEDDING_MODEL_REVISION", "main")
    with pytest.raises(ValueError, match="commit SHA"):
        Settings.from_environment()


def test_rejects_embedding_dimension_mismatch_configuration(monkeypatch):
    monkeypatch.setenv("EMBEDDING_DIMENSION", "0")
    with pytest.raises(ValueError, match="positive"):
        Settings.from_environment()
