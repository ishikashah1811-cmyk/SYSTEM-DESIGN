"""Tests for the test game. They run without a screen:
python -m unittest discover -s game
"""
import json
import os
import socket
import tempfile
import time
import unittest

os.environ.setdefault("SDL_VIDEODRIVER", "dummy")  # no window needed
os.environ.setdefault("PYGAME_HIDE_SUPPORT_PROMPT", "1")

import pygame  # noqa: E402

import game  # noqa: E402


def run(g, seconds, dt=1 / 60):
    for _ in range(round(seconds / dt)):
        g.update(dt)


class GameTest(unittest.TestCase):
    def test_window_title_and_size(self):
        screen = game.make_window()
        try:
            self.assertEqual(pygame.display.get_caption()[0], "StreamLab Game")
            self.assertEqual(screen.get_size(), (1280, 720))
        finally:
            pygame.quit()

    def test_a_flap_goes_up_then_gravity_pulls_down(self):
        g = game.Game()
        g.walls = []  # nothing to hit
        y = g.y
        g.flap()
        run(g, 0.1)
        self.assertLess(g.y, y)
        run(g, 0.4)
        self.assertGreater(g.vy, 0)
        self.assertFalse(g.autopilot)

    def test_the_floor_ends_the_run_and_it_starts_again(self):
        g = game.Game()
        g.flap()  # a person is playing, so no autopilot; and then never flaps again
        for _ in range(180):
            if g.crashed:
                break
            g.update(1 / 60)
        self.assertTrue(g.crashed)
        self.assertEqual(g.crashes, 1)
        crashed_at = g.time
        while g.crashed:
            g.update(1 / 60)
        self.assertAlmostEqual(g.time - crashed_at, game.CRASH_TIME, delta=0.02)
        self.assertEqual((g.y, g.vy, g.score), (game.HEIGHT / 2, 0, 0))
        self.assertGreater(g.walls[0].x, game.WIDTH)  # new walls, off to the right

    def test_hitting_a_wall_ends_the_run(self):
        g = game.Game()
        g.flap()
        g.walls = [game.Wall(game.GLIDER_X - 10, gap_y=100)]  # the glider, at 360, is below the opening
        g.update(1 / 60)
        self.assertTrue(g.crashed)
        y = g.y
        g.flap()  # no flapping after a crash
        g.update(1 / 60)
        self.assertEqual(g.y, y)

    def test_passing_a_wall_scores(self):
        g = game.Game()
        g.walls = [game.Wall(game.GLIDER_X + 40, gap_y=g.y)]
        while not g.walls[0].passed and not g.crashed:
            if g.vy > 0 and g.y > g.walls[0].gap_y:
                g.flap()
            g.update(1 / 60)
        self.assertFalse(g.crashed)
        self.assertEqual((g.score, g.best), (1, 1))

    def test_the_autopilot_flies_without_crashing(self):
        # It keeps the stream busy during benchmarks, so it must not keep dying.
        for seed in range(1, 6):
            for dt in (1 / 60, 1 / 30):
                g = game.Game(seed)
                run(g, 60, dt)
                self.assertEqual(g.crashes, 0, f"seed {seed}, dt {dt}")
                self.assertGreater(g.score, 30)

    def test_the_autopilot_waits_for_a_person(self):
        g = game.Game()
        self.assertTrue(g.autopilot)  # nobody has flapped yet
        g.flap()
        self.assertFalse(g.autopilot)
        run(g, game.AUTOPILOT_AFTER - 0.1)
        self.assertFalse(g.autopilot)
        run(g, 0.2)
        self.assertTrue(g.autopilot)

    def test_runs_and_counts_frames(self):
        with tempfile.TemporaryDirectory() as d:
            shot = os.path.join(d, "frame.png")
            game.main(["--frames", "30", "--screenshot", shot, "--port", "0"])
            image = pygame.image.load(shot)
            self.assertEqual(image.get_size(), (1280, 720))


class RemoteInputTest(unittest.TestCase):
    """Input from the browser, as the server's relay sends it."""

    def setUp(self):
        self.remote = game.RemoteInput(("127.0.0.1", 0))
        self.relay = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    def tearDown(self):
        self.remote.close()
        self.relay.close()

    def send(self, *events):
        for e in events:
            data = e if isinstance(e, bytes) else json.dumps(e).encode()
            self.relay.sendto(data, ("127.0.0.1", self.remote.port))
        time.sleep(0.05)

    def test_a_press_is_one_flap(self):
        self.send({"sid": "a", "seq": 1, "type": "keydown", "key": "Space", "held": ["Space"], "flaps": 1},
                  {"sid": "a", "seq": 2, "type": "state", "held": ["Space"], "flaps": 1},
                  {"sid": "a", "seq": 3, "type": "keyup", "key": "Space", "held": [], "flaps": 1})
        self.assertEqual(self.remote.poll(), (0, 1))
        self.assertEqual(self.remote.poll(), (0, 0))

    def test_a_lost_message_is_made_up_for(self):
        # The key-down never arrived; the key-up carries the count.
        self.send({"sid": "a", "seq": 2, "type": "keyup", "key": "Space", "held": [], "flaps": 1})
        self.assertEqual(self.remote.poll(), (0, 1))
        # Two presses lost (key-downs and key-ups): the next message brings both.
        self.send({"sid": "a", "seq": 9, "type": "mousemove", "x": 0.5, "y": 0.5, "held": [], "flaps": 3})
        self.assertEqual(self.remote.poll(), (0, 2))
        self.assertEqual(self.remote.flaps_total, 3)

    def test_counts_far_ahead_give_few_flaps(self):
        self.send({"sid": "a", "seq": 1, "type": "keydown", "key": "Space", "held": [], "flaps": 1},
                  {"sid": "a", "seq": 2, "type": "keydown", "key": "Space", "held": [], "flaps": 50})
        self.assertEqual(self.remote.poll(), (0, 1 + game.MAX_CATCH_UP))
        # A page open since before the game started: one flap, not 37.
        self.send({"sid": "b", "seq": 80, "type": "keydown", "key": "Space", "held": [], "flaps": 37})
        self.assertEqual(self.remote.poll(), (0, 1))
        # Each page load counts on its own.
        self.send({"sid": "c", "seq": 1, "type": "mousemove", "x": 0.5, "y": 0.5, "held": [], "flaps": 0},
                  {"sid": "c", "seq": 2, "type": "mousedown", "button": 0, "x": 0.5, "y": 0.5, "held": [], "flaps": 1})
        self.assertEqual(self.remote.poll(), (0, 1))

    def test_clients_that_do_not_count(self):
        self.send({"type": "keydown", "key": "ArrowUp"}, {"type": "keydown", "key": "ArrowLeft"},
                  {"type": "mousedown", "button": 0}, {"type": "mousedown", "button": 2})
        self.assertEqual(self.remote.poll(), (0, 2))

    def test_probe_key_presses_are_counted(self):
        self.send({"sid": "a", "seq": 1, "type": "keydown", "key": "KeyP", "held": ["KeyP"], "flaps": 0},
                  {"sid": "a", "seq": 2, "type": "keyup", "key": "KeyP", "held": [], "flaps": 0},
                  {"sid": "a", "seq": 3, "type": "keydown", "key": "KeyP", "held": ["KeyP"], "flaps": 0})
        self.assertEqual(self.remote.poll(), (2, 0))
        self.assertEqual(self.remote.poll(), (0, 0))
        self.assertEqual(self.remote.events, 3)

    def test_ignores_garbage(self):
        self.send(b"not json", b"[1, 2]", b'"text"', {"sid": "a", "flaps": "x"}, {"sid": "a", "flaps": True},
                  {"sid": "a", "seq": 1, "type": "keydown", "key": "Space", "held": [], "flaps": 1})
        self.assertEqual(self.remote.poll(), (0, 1))


class MarkerTest(unittest.TestCase):
    def test_marker_flips_and_is_never_covered(self):
        pygame.font.init()
        screen = pygame.Surface((game.WIDTH, game.HEIGHT))
        font = pygame.font.Font(None, 34)
        g = game.Game()
        g.walls = [game.Wall(0, gap_y=500)]  # a wall over the marker
        g.trail = [(32, 32)] * 5
        g.draw(screen, font, 60)
        center = game.MARKER_SIZE // 2
        self.assertEqual(screen.get_at((center, center))[:3], (0, 0, 0))
        g.flip_marker()
        g.draw(screen, font, 60)
        self.assertEqual(screen.get_at((center, center))[:3], (255, 255, 255))
        self.assertEqual(screen.get_at((game.MARKER_SIZE - 1, game.MARKER_SIZE - 1))[:3], (255, 255, 255))
        g.flip_marker()
        g.draw(screen, font, 60)
        self.assertEqual(screen.get_at((center, center))[:3], (0, 0, 0))


if __name__ == "__main__":
    unittest.main()
