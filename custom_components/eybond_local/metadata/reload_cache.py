"""Publish profile and schema metadata together without a cold interval."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from inspect import signature
from pathlib import Path
from threading import Lock
from typing import Any, Callable


# Keys are (single-argument loader, name). Raw JSON is keyed by resolved Path:
# rebuild it through its logical names, not by reopening obsolete draft files.
_Cache = dict[tuple[Callable, str | Path], Any]
_live: _Cache = {}
_private: ContextVar[_Cache | None] = ContextVar("eybond_metadata", default=None)
_publish_lock = Lock()


@contextmanager
def isolated_metadata_cache():
    """Keep fresh executor-side validation private, including nested extends."""
    staged: _Cache = {}
    token = _private.set(staged)
    try:
        yield staged
    finally:
        _private.reset(token)


def cached_metadata(loader):
    """Memoize one profile/schema loader in the current generation."""
    params = signature(loader)
    parameter = next(iter(params.parameters))

    @wraps(loader)
    def cached(*args, **kwargs):
        if kwargs:
            name = params.bind(*args, **kwargs).arguments[parameter]
        else:
            name, = args
        cache = _private.get()
        if cache is None:
            cache = _live
        key = (cached, name)
        if key not in cache:
            # No filesystem work or parsing while holding the publication lock.
            value = loader(name)
            with _publish_lock:
                cache.setdefault(key, value)
        result = cache[key]
        if isinstance(result, FileNotFoundError):
            raise FileNotFoundError(*result.args)
        return result

    def clear():
        # Only used for a change of config root or explicit cold-start tests.
        global _live
        with _publish_lock:
            _live = {key: value for key, value in _live.items() if key[0] is not cached}

    cached.cache_clear = clear
    return cached


def _rebuild(prepare):
    with _publish_lock:
        previous = _live
        keys = tuple(previous)
    with isolated_metadata_cache() as staged:
        extra = prepare() if prepare is not None else None
        for loader, name in keys:
            if isinstance(name, Path):
                continue
            try:
                loader(name)
            except FileNotFoundError as exc:
                # An outgoing entry may still poll a deleted local-only draft.
                # Preserve "not found" without stale controls or repeated disk I/O.
                staged[loader, name] = FileNotFoundError(*exc.args)
        return previous, len(keys), staged, extra


async def async_refresh_metadata_caches(hass, *, prepare=None, validate=None):
    """Build on a worker, then switch once on the loop, never between two reads.

    prepare is an optional, repeatable loader for a newly selected overlay.
    validate checks the current entry on the loop before anything is published.
    A simultaneous refresh or first load by another entry must not lose a key.
    """
    global _live
    while True:
        previous, size, staged, extra = await hass.async_add_executor_job(_rebuild, prepare)
        result = validate(extra) if validate is not None else extra
        with _publish_lock:
            if previous is _live and len(previous) == size:
                _live = staged
                return result
