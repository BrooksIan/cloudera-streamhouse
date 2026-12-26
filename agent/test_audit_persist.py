"""Host-side tests for Chroma persist-cap helpers. Stdlib only."""

import os
import tempfile
import unittest

import audit_memory


class AuditPersistTest(unittest.TestCase):
    def test_sparse_link_lists_count_toward_the_cap(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "link_lists.bin")
            with open(path, "wb") as handle:
                handle.truncate(audit_memory.MAX_PERSIST_BYTES + 1)
            self.assertTrue(audit_memory.persist_over_cap(root))
            audit_memory._reset_persist(root)
            self.assertFalse(audit_memory.persist_over_cap(root))

    def test_small_persist_dir_stays_under_cap(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "chroma.sqlite3")
            with open(path, "wb") as handle:
                handle.write(b"ok")
            self.assertFalse(audit_memory.persist_over_cap(root))


if __name__ == "__main__":
    unittest.main()
