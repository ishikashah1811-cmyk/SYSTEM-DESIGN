"""Tests for the test game. They run without a screen:
python -m unittest discover -s game
"""
import os
import tempfile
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
            game.main(["--frames", "30", "--screenshot", shot])
            image = pygame.image.load(shot)
            self.assertEqual(image.get_size(), (1280, 720))


if __name__ == "__main__":
    unittest.main()
