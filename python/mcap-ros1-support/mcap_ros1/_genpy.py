"""The genpy package that decoded messages are built on."""

try:
    # If the user has genpy on their PATH from an existing ROS1 environment, use that.
    # This ensures that `isinstance(msg, genpy.Message)` succeeds on objects returned
    # by decode().
    import genpy  # type: ignore
    from genpy import Message as _  # type: ignore # noqa: F401
except ImportError:
    from ._vendor import genpy  # type: ignore # noqa: F401
