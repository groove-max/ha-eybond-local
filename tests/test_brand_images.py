"""Check the packaged brand even when the Docker-based Hassfest job is absent."""

from pathlib import Path
import struct
import unittest


BRAND = Path(__file__).resolve().parents[1] / "custom_components" / "eybond_local" / "brand"


class BrandImagesTest(unittest.TestCase):
    def test_required_icons_have_native_dimensions(self):
        for name, size in (("icon.png", 256), ("icon@2x.png", 512)):
            with self.subTest(name=name):
                header = (BRAND / name).read_bytes()[:24]
                self.assertEqual(header[:8], b"\x89PNG\r\n\x1a\n")
                self.assertEqual(header[12:16], b"IHDR")
                self.assertEqual(struct.unpack(">II", header[16:24]), (size, size))

    def test_variants_do_not_duplicate_home_assistant_fallbacks(self):
        for suffix in (".png", "@2x.png"):
            for stem, fallback in (
                ("logo", "icon"),
                ("dark_icon", "icon"),
                ("dark_logo", "dark_icon" if (BRAND / f"dark_icon{suffix}").exists() else "logo"),
            ):
                path = BRAND / f"{stem}{suffix}"
                if not path.exists():
                    continue
                other = BRAND / f"{fallback}{suffix}"
                if not other.exists():
                    other = BRAND / f"icon{suffix}"
                with self.subTest(name=path.name):
                    self.assertFalse(
                        path.read_bytes() == other.read_bytes(),
                        f"Remove {path.name}: Home Assistant already uses {other.name}",
                    )
