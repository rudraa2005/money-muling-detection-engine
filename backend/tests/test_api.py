from pathlib import Path

from fastapi.testclient import TestClient

from app.main import app
from api import routes

SAMPLE = Path(__file__).resolve().parents[1] / "data" / "money_muling_test_dataset.csv"


def test_sample_upload_and_default_history():
    with TestClient(app) as client:
        response = client.post(
            "/upload", files={"file": (SAMPLE.name, SAMPLE.read_bytes(), "text/csv")},
        )
        assert response.status_code == 200, response.text
        report = response.json()
        assert report["suspicious_accounts"]
        assert report["fraud_rings"]
        summary = report["summary"]
        assert 0 <= summary["mean_rule_risk"] <= 100
        assert 0 <= summary["mean_final_risk"] <= 100
        if summary["ml_model_available"]:
            assert 0 <= summary["mean_ml_risk"] <= 100
        else:
            assert summary["mean_ml_risk"] is None
        assert client.get("/history").json() == {"status": "disabled", "items": []}
        assert client.get("/history/1").status_code == 404


def test_upload_limits(monkeypatch):
    sample = SAMPLE.read_bytes()
    with TestClient(app) as client:
        monkeypatch.setattr(routes, "MAX_TRANSACTIONS", 1)
        response = client.post("/upload", files={"file": (SAMPLE.name, sample, "text/csv")})
        assert response.status_code == 413
        monkeypatch.setattr(routes, "MAX_UPLOAD_BYTES", 10)
        response = client.post("/upload", files={"file": (SAMPLE.name, sample, "text/csv")})
        assert response.status_code == 413
