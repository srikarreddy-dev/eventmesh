import subprocess
import tempfile
import unittest
from pathlib import Path

from release_inventory import encode, inventory


class InventoryTests(unittest.TestCase):
    def test_clean_and_dirty_revision(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def git(*args):
                subprocess.run(["git", "-C", directory, *args], check=True,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            git("init")
            (root / "sample.txt").write_bytes(b"hello")
            git("add", "sample.txt")
            git("-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                "commit", "-m", "fixture")
            first = inventory(root)
            self.assertEqual(encode(first), encode(inventory(root)))
            self.assertEqual(first["files"][0]["size"], 5)
            (root / "untracked.txt").write_text("ignored")
            self.assertEqual(first, inventory(root))
            (root / "sample.txt").write_bytes(b"changed")
            with self.assertRaises(ValueError):
                inventory(root)


if __name__ == "__main__":
    unittest.main()
