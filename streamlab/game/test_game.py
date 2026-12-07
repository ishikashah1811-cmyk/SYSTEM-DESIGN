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


class GameTest(unittest.TestCase):
    def test_window_title_and_size(self):
        screen = game.make_window()
        try:
            self.assertEqual(pygame.display.get_caption()[0], "StreamLab Game")
            self.assertEqual(screen.get_size(), (1280, 720))
        finally:
            pygame.quit()

    def test_player_moves_and_stays_on_screen(self):
        g = game.Game()
        x, y = g.player.topleft
        g.held = {"right"}
        g.update(0.5)
        self.assertEqual(g.player.topleft, (x + game.PLAYER_SPEED // 2, y))
        g.held = {"left", "up"}
        for _ in range(100):
            g.update(0.1)
        self.assertEqual(g.player.topleft, (0, 0))
        g.held = {"right", "down"}
        for _ in range(100):
            g.update(0.1)
        self.assertEqual(g.player.bottomright, (1280, 720))

    def test_background_moves_without_input(self):
        g = game.Game()
        before = [(o.x, o.y) for o in g.orbs]
        g.update(0.1)
        self.assertNotEqual(before, [(o.x, o.y) for o in g.orbs])
        self.assertEqual(g.player.center, (640, 360))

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

    def test_held_keys_move_the_player(self):
        self.send({"seq": 1, "type": "keydown", "key": "ArrowRight", "held": ["ArrowRight"]},
                  {"seq": 2, "type": "keydown", "key": "KeyW", "held": ["ArrowRight", "KeyW", "ShiftLeft"]})
        self.remote.poll(100.0)
        self.assertEqual(self.remote.held, {"right", "up"})
        g = game.Game()
        x, y = g.player.topleft
        g.held = self.remote.held
        g.update(0.1)
        self.assertGreater(g.player.x, x)
        self.assertLess(g.player.y, y)

        self.send({"seq": 3, "type": "keyup", "key": "KeyW", "held": ["ArrowRight"]})
        self.remote.poll(100.1)
        self.assertEqual(self.remote.held, {"right"})
        # A mouse event without "held" changes nothing.
        self.send({"seq": 4, "type": "mousemove", "x": 0.5, "y": 0.5, "held": None})
        self.remote.poll(100.2)
        self.assertEqual(self.remote.held, {"right"})

    def test_keys_are_let_go_when_input_stops(self):
        # The key-up never arrives: lost, or the browser closed.
        self.send({"seq": 1, "type": "keydown", "key": "ArrowLeft", "held": ["ArrowLeft"]})
        self.remote.poll(100.0)
        self.assertEqual(self.remote.held, {"left"})
        self.remote.poll(100.0 + game.REMOTE_TIMEOUT / 2)
        self.assertEqual(self.remote.held, {"left"})
        self.remote.poll(100.0 + game.REMOTE_TIMEOUT + 0.01)
        self.assertEqual(self.remote.held, set())

    def test_probe_key_presses_are_counted(self):
        self.send({"seq": 1, "type": "keydown", "key": "KeyP", "held": ["KeyP"]},
                  {"seq": 2, "type": "keyup", "key": "KeyP", "held": []},
                  {"seq": 3, "type": "keydown", "key": "KeyP", "held": ["KeyP"]})
        self.assertEqual(self.remote.poll(100.0), 2)
        self.assertEqual(self.remote.poll(100.1), 0)
        self.assertEqual(self.remote.events, 3)

    def test_left_click_moves_the_player(self):
        self.send({"seq": 1, "type": "mousemove", "x": 0.1, "y": 0.1, "held": []},
                  {"seq": 2, "type": "mousedown", "button": 2, "x": 0.9, "y": 0.9, "held": []},
                  {"seq": 3, "type": "mousedown", "button": 0, "x": 0.25, "y": 0.75, "held": []})
        self.remote.poll(100.0)
        self.assertEqual(self.remote.clicks, [(0.25, 0.75)])
        g = game.Game()
        g.move_player_to(*self.remote.clicks[0])
        self.assertEqual(g.player.center, (320, 540))
        g.move_player_to(1.0, 0.0)  # kept on screen
        self.assertEqual(g.player.topright, (1280, 0))
        self.remote.poll(100.1)
        self.assertEqual(self.remote.clicks, [])

    def test_ignores_garbage(self):
        self.send(b"not json", b"[1, 2]", b'"text"', {"type": "keydown", "key": "ArrowUp", "held": ["ArrowUp"]})
        self.remote.poll(100.0)
        self.assertEqual(self.remote.held, {"up"})


class MarkerTest(unittest.TestCase):
    def test_marker_flips_and_is_never_covered(self):
        pygame.font.init()
        screen = pygame.Surface((game.WIDTH, game.HEIGHT))
        font = pygame.font.Font(None, 34)
        g = game.Game()
        for orb in g.orbs:  # put every orb over the marker
            orb.x, orb.y = 32, 32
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
