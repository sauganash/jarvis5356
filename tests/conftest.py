import pytest

from jarvis.config import Settings


@pytest.fixture
def settings(tmp_path) -> Settings:
    return Settings(
        _env_file=None,
        secrets_dir=tmp_path / "secrets",
        google_account="Me@Example.com",
        pubsub_subscription="projects/my-proj-1/subscriptions/jarvis-gmail-push",
        pubsub_push_audience="https://hooks.example.com/hooks/gmail",
        pubsub_push_sa_email="push@my-proj-1.iam.gserviceaccount.com",
        webhook_max_body=2048,
        webhook_rate_burst=100,
    )
