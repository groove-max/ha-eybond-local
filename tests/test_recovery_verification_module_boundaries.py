"""Architecture guards for the typed recovery-verification module family."""

from __future__ import annotations

import ast
import hashlib
from pathlib import Path
import sys
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

_RECOVERY = (
    REPO_ROOT
    / "custom_components"
    / "eybond_local"
    / "connection"
    / "recovery"
)
_FAMILY_NAMES = (
    "verification.py",
    "verification_models.py",
    "verification_engine.py",
    "verification_transaction.py",
    "verification_channel.py",
)
_FAMILY = tuple(_RECOVERY / name for name in _FAMILY_NAMES)
_ORIGINAL_DEFINITION_DIGEST = (
    "bc9427d9ff36b43b8c8fcf9df3f7d72f289df231aba016c3a106589e10692f8e"
)


def _tree(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def _definitions(path: Path) -> list[tuple[str, str]]:
    return [
        (type(node).__name__, node.name)
        for node in ast.walk(_tree(path))
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
    ]


class RecoveryVerificationModuleBoundaryTests(unittest.TestCase):
    def test_verification_root_is_a_small_definition_free_api_facade(self) -> None:
        root = _RECOVERY / "verification.py"
        self.assertLessEqual(len(root.read_text(encoding="utf-8").splitlines()), 120)
        self.assertEqual(_definitions(root), [])

    def test_original_definition_multiset_is_preserved_exactly_once(self) -> None:
        definitions = [item for path in _FAMILY for item in _definitions(path)]
        # Keep the original fingerprint; the new compound read (and only
        # its nested continuity check) belongs on the exact-session channel.
        channel_class = next(
            n for n in _tree(_RECOVERY / "verification_channel.py").body
            if isinstance(n, ast.ClassDef) and n.name == "ObservedSessionRestartChannel"
        )
        reader = next(n for n in channel_class.body if isinstance(n, ast.AsyncFunctionDef)
                      and n.name == "async_read_endpoint_state")
        self.assertTrue(any(isinstance(n, ast.FunctionDef) and n.name == "check_session" for n in reader.body))
        definitions.remove(("AsyncFunctionDef", reader.name))
        definitions.remove(("FunctionDef", "check_session"))
        # Shared freshness filter and read-only restart observers.
        # Keep the original decomposition fingerprint intact.
        engine = next(
            node for node in _tree(_RECOVERY / "verification_engine.py").body
            if isinstance(node, ast.ClassDef) and node.name == "_ControlledResetRecoveryEngine"
        )
        for extension in (
            ("FunctionDef", "_fresh_sessions"),
            ("AsyncFunctionDef", "_async_observe_unconfirmed_restart"),
            ("AsyncFunctionDef", "_async_observe_operator_overlap"),
        ):
            self.assertEqual(definitions.count(extension), 1)
            self.assertIn(extension, [(type(n).__name__, getattr(n, "name", "")) for n in engine.body])
            definitions.remove(extension)
        channel = next(
            node for node in _tree(_RECOVERY / "verification_channel.py").body
            if isinstance(node, ast.ClassDef) and node.name == "ObservedSessionRestartChannel"
        )
        for method in ("async_check_stalled_restart", "async_read_verification_endpoint"):
            extension = ("AsyncFunctionDef", method)
            self.assertEqual(definitions.count(extension), 1)
            self.assertIn(extension, [(type(n).__name__, getattr(n, "name", "")) for n in channel.body])
            definitions.remove(extension)
        payload = "\n".join(
            f"{kind}:{name}" for kind, name in sorted(definitions)
        ).encode()
        self.assertEqual(len(definitions), 83)
        self.assertEqual(len(set(definitions)), 70)
        self.assertEqual(hashlib.sha256(payload).hexdigest(), _ORIGINAL_DEFINITION_DIGEST)

    def test_recovery_responsibilities_have_one_concrete_owner(self) -> None:
        expected = {
            "RecoveryVerificationOutcome": "verification_models.py",
            "CallbackRecoveryRoute": "verification_models.py",
            "_ControlledResetRecoveryEngine": "verification_engine.py",
            "InboundRecoveryVerifier": "verification_engine.py",
            "CallbackRecoveryVerifier": "verification_engine.py",
            "ObservedSessionRestartChannel": "verification_channel.py",
            "registry_sessions_projection": "verification_transaction.py",
            "async_run_callback_recovery_transaction": "verification_transaction.py",
        }
        actual: dict[str, list[str]] = {name: [] for name in expected}
        for path in _FAMILY:
            for node in _tree(path).body:
                if (
                    isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
                    and node.name in actual
                ):
                    actual[node.name].append(path.name)
        self.assertEqual(actual, {name: [owner] for name, owner in expected.items()})

    def test_implementation_modules_do_not_import_the_facade_backwards(self) -> None:
        for path in _FAMILY[1:]:
            source = path.read_text(encoding="utf-8")
            self.assertNotIn("from .verification import", source, msg=path.name)

    def test_channel_owns_no_callback_trigger_or_recovery_state_machine(self) -> None:
        source = (_RECOVERY / "verification_channel.py").read_text(encoding="utf-8")
        self.assertNotIn("async_send_callback_trigger", source)
        self.assertNotIn("get_callback_trigger_ledger", source)
        self.assertNotIn("_ControlledResetRecoveryEngine", source)

    def test_facade_exports_exact_concrete_types(self) -> None:
        from custom_components.eybond_local.connection.recovery import verification
        from custom_components.eybond_local.connection.recovery.verification_channel import (
            ObservedSessionRestartChannel,
        )
        from custom_components.eybond_local.connection.recovery.verification_engine import (
            CallbackRecoveryVerifier,
            InboundRecoveryVerifier,
        )
        from custom_components.eybond_local.connection.recovery.verification_models import (
            RecoveryVerificationOutcome,
        )

        self.assertIs(
            verification.ObservedSessionRestartChannel,
            ObservedSessionRestartChannel,
        )
        self.assertIs(verification.CallbackRecoveryVerifier, CallbackRecoveryVerifier)
        self.assertIs(verification.InboundRecoveryVerifier, InboundRecoveryVerifier)
        self.assertIs(
            verification.RecoveryVerificationOutcome,
            RecoveryVerificationOutcome,
        )


if __name__ == "__main__":
    unittest.main()
