"""Synthetic repository identity checks; no Kitty process is needed."""
import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("watcher", Path(__file__).with_name("sinex_watcher.py"))
watcher = importlib.util.module_from_spec(spec)
spec.loader.exec_module(watcher)

class IdentityTests(unittest.TestCase):
    def test_worktrees_share_capture_identity_and_missing_repo_stays_unknown(self):
        with tempfile.TemporaryDirectory(prefix="sinex-identity-", dir=os.environ.get("TMPDIR", "/realm/tmp/work")) as tmp:
            root = Path(tmp) / "repo"
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            subprocess.run(["git", "-C", str(root), "-c", "user.name=Example", "-c", "user.email=example@example.invalid",
                            "commit", "-q", "--allow-empty", "-m", "Synthetic root"], check=True)
            tree = Path(tmp) / "worktree"
            subprocess.run(["git", "-C", str(root), "worktree", "add", "-q", "-b", "work", str(tree)], check=True)
            main = watcher._git_identity(str(root))
            linked = watcher._git_identity(str(tree))
            self.assertEqual(main["common_dir"], linked["common_dir"])
            self.assertEqual(main["root_commits"], linked["root_commits"])
            self.assertEqual(linked["branch"], "work")
            self.assertIsNone(watcher._git_identity(tmp))
            self.assertIsNone(watcher._git_identity(None))

class ExecutionTokenTests(unittest.TestCase):
    def test_a_command_carries_the_token_its_shell_set_and_forgets_it_after(self):
        sent = []
        saved = watcher._write, watcher._git_identity
        watcher._write = sent.append
        watcher._git_identity = lambda cwd: None
        self.addCleanup(lambda: setattr(watcher, "_write", saved[0]))
        self.addCleanup(lambda: setattr(watcher, "_git_identity", saved[1]))

        class Window:
            id = 7
            cwd_of_child = None
            title = "zsh"

            def cmd_output(self, as_ansi=True):
                return "out"

        window = Window()
        token = "01900000-0000-7000-8000-000000000001"
        watcher.on_set_user_var(None, window, {"key": "sinex_execution", "value": token})
        watcher.on_cmd_startstop(None, window, {"is_start": True, "cmdline": "ls"})
        watcher.on_cmd_startstop(None, window, {"is_start": False, "cmdline": "ls", "exit_status": 0})
        watcher.on_cmd_startstop(None, window, {"is_start": True, "cmdline": "pwd"})
        self.assertEqual([line.get("execution") for line in sent], [token, token, None])
        watcher.on_set_user_var(None, window, {"key": "other", "value": "x"})
        self.assertNotIn(window.id, watcher._execution)

class ScrollbackTests(unittest.TestCase):
    """A window whose history holds `capacity` rows, driven through the
    watcher's periodic send."""

    def setUp(self):
        self.sent = []
        saved = watcher._write, watcher._git_identity
        watcher._write = self.sent.append
        watcher._git_identity = lambda cwd: None
        self.addCleanup(lambda: setattr(watcher, "_write", saved[0]))
        self.addCleanup(lambda: setattr(watcher, "_git_identity", saved[1]))
        self.addCleanup(watcher._sent.clear)
        self.addCleanup(watcher._finished.clear)

    def window(self, capacity):
        class History:
            count = 0

        class Screen:
            historybuf = History()
            history_line_added_count = 0

            def is_using_alternate_linebuf(self):
                return False

        class Window:
            id = 11
            cwd_of_child = None
            title = "zsh"
            screen = Screen()
            printed = []

            def print_rows(self, count):
                """`count` more rows scroll off the screen into the history."""
                first = self.screen.history_line_added_count
                self.printed.extend(f"row {first + i}\r\n" for i in range(count))
                self.screen.history_line_added_count += count
                self.screen.historybuf.count = min(capacity, len(self.printed))

            def as_text(self, as_ansi=True, add_history=True, add_wrap_markers=True):
                kept = self.printed[-capacity:] if capacity else []
                return "".join(kept) + "prompt"

        return Window()

    def test_rows_read_between_sends_are_sent_once_with_no_loss(self):
        window = self.window(capacity=10)
        window.print_rows(4)
        watcher._scrollback(window, False)
        window.print_rows(3)
        watcher._scrollback(window, False)
        watcher._scrollback(window, False)
        self.assertEqual(
            [line["text"] for line in self.sent],
            ["row 0\r\nrow 1\r\nrow 2\r\nrow 3\r\n", "row 4\r\nrow 5\r\nrow 6\r\n"],
        )
        self.assertTrue(all("rows_lost" not in line for line in self.sent))

    def test_rows_that_scrolled_out_between_sends_are_counted_as_lost(self):
        window = self.window(capacity=10)
        window.print_rows(4)
        watcher._scrollback(window, False)
        # 25 more rows into a history of 10: rows 4 to 18 left it unread.
        window.print_rows(25)
        watcher._scrollback(window, False)
        second = self.sent[1]
        self.assertEqual(second["rows_lost"], 15)
        self.assertEqual(second["from_line"], 0)
        self.assertEqual(second["text"], "".join(f"row {i}\r\n" for i in range(19, 29)))
        # Nothing new afterwards: no event and no second count of the loss.
        watcher._scrollback(window, False)
        self.assertEqual(len(self.sent), 2)

    def test_a_window_without_history_reports_every_row_lost(self):
        window = self.window(capacity=0)
        window.print_rows(6)
        watcher._scrollback(window, False)
        self.assertEqual(self.sent[0]["rows_lost"], 6)
        self.assertEqual(self.sent[0]["text"], "")


if __name__ == "__main__":
    unittest.main()
