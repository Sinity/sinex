"""Synthetic repository identity checks; no Kitty process is needed."""
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("watcher", Path(__file__).with_name("sinex_watcher.py"))
watcher = importlib.util.module_from_spec(spec)
spec.loader.exec_module(watcher)

class IdentityTests(unittest.TestCase):
    def test_worktrees_share_capture_identity_and_missing_repo_stays_unknown(self):
        with tempfile.TemporaryDirectory(prefix="sinex-identity-") as tmp:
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
    class Window:
        cwd_of_child = None

        def __init__(self, window_id, output):
            from types import SimpleNamespace
            self.id = window_id
            self.output = output
            self.screen = SimpleNamespace(
                is_using_alternate_linebuf=lambda: False,
                cmd_output=self.cmd_output,
            )
            self.anchored = True

        def cmd_output(self, which, append, as_ansi, wrap):
            append(("\x1b[m\x1b]133;C\x1b\\" if self.anchored else "") + self.output)

    def setUp(self):
        from types import ModuleType, SimpleNamespace
        from unittest.mock import patch

        kitty = ModuleType("kitty")
        window = ModuleType("kitty.window")
        window.CommandOutput = SimpleNamespace(last_run=0)
        modules = patch.dict("sys.modules", {"kitty": kitty, "kitty.window": window})
        modules.start()
        self.addCleanup(modules.stop)
        self.lines = []
        send = watcher._queue_output
        watcher._queue_output = self.lines.append
        self.addCleanup(lambda: setattr(watcher, "_queue_output", send))
        self.addCleanup(watcher._execution.clear)

    def mark(self, window, token, end=False):
        key = "sinex_execution_end" if end else "sinex_execution"
        watcher.on_set_user_var(None, window, {"key": key, "value": token})

    def kitty(self, window, start=False):
        watcher.on_cmd_startstop(None, window, {"is_start": start})

    def test_concurrent_windows_do_not_borrow_each_others_output(self):
        first = "01900000-0000-7000-8000-000000000001"
        second = "01900000-0000-7000-8000-000000000002"
        a, b = self.Window(1, "first"), self.Window(2, "")
        self.mark(a, first)
        self.kitty(a, start=True)
        self.mark(b, second)
        self.kitty(b, start=True)
        self.mark(b, second, end=True)
        self.kitty(b)
        self.mark(a, first, end=True)
        self.kitty(a)
        self.assertEqual(
            [(line["execution"], line["output"], line["output_coverage"]) for line in self.lines],
            [(second, "", "complete"), (first, "first", "complete")],
        )

    def test_missing_wrong_or_restarted_boundary_never_borrows_last_output(self):
        first = "01900000-0000-7000-8000-000000000001"
        second = "01900000-0000-7000-8000-000000000002"
        w = self.Window(3, "stale")
        self.mark(w, first)
        self.kitty(w)  # the old Kitty end arrived before the new start
        self.kitty(w, start=True)
        self.mark(w, first, end=True)
        self.kitty(w)
        self.mark(w, first)
        self.kitty(w, start=True)
        self.mark(w, second, end=True)
        self.kitty(w)
        self.mark(w, first)
        self.kitty(w, start=True)
        watcher._execution.clear()  # watcher restarted in the middle
        self.mark(w, first, end=True)
        self.kitty(w)
        self.assertEqual(self.lines, [])

    def test_history_loss_marks_the_retained_text_partial(self):
        w = self.Window(4, "retained")
        token = "01900000-0000-7000-8000-000000000001"
        self.mark(w, token)
        self.kitty(w, start=True)
        w.anchored = False
        self.mark(w, token, end=True)
        self.kitty(w)
        self.assertEqual(self.lines[0]["output_coverage"], "partial")
        self.assertNotIn("output", self.lines[0])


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
