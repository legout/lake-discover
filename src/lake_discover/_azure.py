"""The optional Azure identity bridge for ``az://`` roots (C1): ``--auth azure-default`` only.

Imported when an az:// root is planned. azure-identity supplies a bearer token and nothing else: every byte
moves through obstore. Nothing here logs or returns SDK text; a failure is reported by its exception class.
"""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from obstore.store import AzureCredential

EXTRA = 'Azure access needs the optional extra: uv sync --extra azure (or pip install "lake-discover[azure]")'
SCOPE = "https://storage.azure.com/.default"


class BearerCredentials:
    """obstore's credential hook in front of azure-identity's DefaultAzureCredential.

    The credential is built on first use; obstore asks again once the token has expired. A failure ends that
    access with an error and never continues anonymously or with another credential.
    """

    def __init__(self, credential_class: Any):
        self.credential_class, self.credential, self.error = credential_class, None, None
        self._lock = threading.Lock()

    def __call__(self) -> AzureCredential:
        self.error = None
        try:
            with self._lock:
                self.credential = self.credential or self.credential_class()
            token = self.credential.get_token(SCOPE)
            return {"token": token.token, "expires_at": datetime.fromtimestamp(token.expires_on, UTC)}
        except Exception as e:  # SDK text may name files, tenants or tokens: the class name only
            self.error = type(e).__name__
            raise


def resolve(auth: str | None) -> BearerCredentials:
    if auth != "azure-default":
        raise ValueError("--auth must be azure-default for an az:// root")
    try:
        from azure.identity import DefaultAzureCredential  # pyright: ignore[reportMissingImports]  # optional extra
    except ImportError:
        raise ImportError(EXTRA) from None
    return BearerCredentials(DefaultAzureCredential)
