"""`keys.get_secret_that_may_not_exist`: a secret that is absent is None; any other failure raises."""

import pytest
from google.api_core import exceptions

from adapters import keys


@pytest.mark.parametrize(
    "error",
    [
        exceptions.NotFound("Secret [projects/p/secrets/X] not found or has no versions."),
        exceptions.PermissionDenied("Permission 'secretmanager.versions.access' denied."),
        exceptions.FailedPrecondition("Secret version is in DESTROYED state."),
    ],
    ids=["not found", "permission denied", "version disabled or destroyed"],
)
def test_a_secret_with_no_value_to_read_is_none(monkeypatch, error):
    def absent(secret_name, version_id="latest"):
        raise error

    monkeypatch.setattr(keys, "get_secret", absent)

    assert keys.get_secret_that_may_not_exist("API_GITHUB_SSH_ID_RSA") is None


@pytest.mark.parametrize(
    "error",
    [
        exceptions.ServiceUnavailable("The service is currently unavailable."),
        exceptions.DeadlineExceeded("Deadline exceeded."),
        exceptions.Unauthenticated("Request had invalid authentication credentials."),
        RuntimeError("boom"),
    ],
    ids=["unavailable", "deadline exceeded", "unauthenticated", "anything else"],
)
def test_a_failure_to_read_a_secret_is_raised(monkeypatch, error):
    def failing(secret_name, version_id="latest"):
        raise error

    monkeypatch.setattr(keys, "get_secret", failing)

    with pytest.raises(type(error)):
        keys.get_secret_that_may_not_exist("API_GITHUB_SSH_ID_RSA")


def test_a_secret_that_exists_is_its_value():
    assert keys.get_secret_that_may_not_exist("HUGGING_FACE_REPO_URL") == (
        "fake-HUGGING_FACE_REPO_URL"
    )
