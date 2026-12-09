"""The local stack stays local: published ports bind to loopback and no real secret is
hardcoded in the Metabase setup script."""
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_every_published_port_binds_to_loopback():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    published = [
        (name, str(port))
        for name, service in compose["services"].items()
        for port in service.get("ports", [])
    ]
    assert published, "expected the stack to publish some ports"
    for name, port in published:
        assert port.startswith("127.0.0.1:"), f"{name} publishes {port} on every interface"


def test_metabase_password_comes_from_the_environment():
    src = (ROOT / "scripts" / "setup_metabase.py").read_text(encoding="utf-8")
    assert "Lakehouse!2026aak" not in src
    assert 'os.getenv("METABASE_ADMIN_PASSWORD"' in src
    env_example = (ROOT / ".env.example").read_text(encoding="utf-8")
    assert "METABASE_ADMIN_PASSWORD=" in env_example
