from app.api.main import app


def test_app_is_created():
    assert app is not None
