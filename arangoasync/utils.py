__all__ = ["encode_path_param"]

from typing import Any
from urllib.parse import quote

from arangoasync.exceptions import PathParameterError


def encode_path_param(value: Any) -> str:
    """Encode a value so that it stays within a single request path segment.

    Args:
        value (Any): Raw value, for example a name or an ID.

    Returns:
        str: Percent-encoded value.

    Raises:
        PathParameterError: If value is empty, "." or "..". HTTP clients resolve
            the dots even when they are percent-encoded.
    """
    segment = str(value)
    if segment in ("", ".", ".."):
        raise PathParameterError(f'Bad request path parameter "{segment}"')
    # Punctuation which is valid in a path segment (RFC 3986) is left as it is.
    return quote(segment, safe="!$&'()*+,;=:@")
