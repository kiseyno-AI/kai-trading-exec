"""Codex development sessions must start with the user's working model."""

import tomllib
from pathlib import Path


def test_project_does_not_pin_the_developer_model():
    config = Path(__file__).resolve().parents[1] / ".codex" / "config.toml"
    settings = tomllib.loads(config.read_text())
    assert "model" not in settings
    assert settings["model_reasoning_effort"] == "high"
