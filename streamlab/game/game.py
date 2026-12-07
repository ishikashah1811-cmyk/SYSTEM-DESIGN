"""StreamLab test game: the window the server captures and streams.

A player square you move with the arrow keys or WASD, over a background that
is always moving, so that compression and packet loss show up on screen. A
frame counter in the corner tells frames apart in the stream.

The browser's keys arrive as JSON over UDP on 127.0.0.1:9000, from the
server's input relay. A left click in the browser moves the player there.
Pressing P (in the browser or here) flips the latency
marker, the square in the top-left corner, between black and white: the
browser times how long the flip takes to show up in the video.

Run it with:  python game/game.py
"""
import argparse
import json
import math
import os
import random
import socket
import sys
import time

os.environ.setdefault("PYGAME_HIDE_SUPPORT_PROMPT", "1")
import pygame  # noqa: E402

TITLE = "StreamLab Game"  # ffmpeg finds the window by this exact title
WIDTH, HEIGHT = 1280, 720
FPS = 60

BACKGROUND = (14, 18, 32)
GRID = (32, 40, 64)
PLAYER = (255, 214, 10)
PLAYER_EDGE = (255, 255, 255)
TEXT = (230, 236, 245)
ORB_COLORS = [(255, 89, 94), (138, 201, 38), (25, 130, 196), (106, 76, 147), (255, 146, 76), (54, 214, 231)]

PLAYER_SIZE = 48
PLAYER_SPEED = 420  # pixels per second
GRID_STEP = 40
GRID_SPEED = (60, 35)  # pixels per second, x and y

# Keys that move the player, by direction.
KEYS = {
    "left": (pygame.K_LEFT, pygame.K_a),
    "right": (pygame.K_RIGHT, pygame.K_d),
    "up": (pygame.K_UP, pygame.K_w),
    "down": (pygame.K_DOWN, pygame.K_s),
}
# The same keys as the browser names them (KeyboardEvent.code).
CODES = {
    "ArrowLeft": "left", "KeyA": "left",
    "ArrowRight": "right", "KeyD": "right",
    "ArrowUp": "up", "KeyW": "up",
    "ArrowDown": "down", "KeyS": "down",
}

INPUT_ADDR = ("127.0.0.1", 9000)  # where the server's input relay sends key presses
PROBE_KEY = "KeyP"  # flips the latency marker
# Keys from the browser are let go if nothing arrives for this long. The
# browser repeats the held keys every 100ms, so this only happens when a
# key-up was lost on the way or the browser went away.
REMOTE_TIMEOUT = 0.5  # seconds

MARKER_SIZE = 64  # the latency marker: a square in the top-left corner
MARKER_COLORS = ((0, 0, 0), (255, 255, 255))  # black, then white after a flip


class Orb:
    """A circle bouncing around the screen."""

    def __init__(self, rng):
        self.r = rng.randint(18, 46)
        self.x = rng.uniform(self.r, WIDTH - self.r)
        self.y = rng.uniform(self.r, HEIGHT - self.r)
        angle = rng.uniform(0, 2 * math.pi)
        speed = rng.uniform(120, 320)
        self.vx, self.vy = speed * math.cos(angle), speed * math.sin(angle)
        self.color = rng.choice(ORB_COLORS)

    def update(self, dt):
        self.x += self.vx * dt
        self.y += self.vy * dt
        if not self.r <= self.x <= WIDTH - self.r:
            self.vx = -self.vx
            self.x = min(max(self.x, self.r), WIDTH - self.r)
        if not self.r <= self.y <= HEIGHT - self.r:
            self.vy = -self.vy
            self.y = min(max(self.y, self.r), HEIGHT - self.r)


class RemoteInput:
    """Key presses from the browser, arriving over UDP from the server.

    Each event carries every key held down after it ("held"), so the player
    moves by the newest event alone: a lost key-up is fixed by the next
    event.
    """

    def __init__(self, addr=INPUT_ADDR):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(addr)
        self.sock.setblocking(False)  # the game never waits for input
        self.held = set()  # directions held in the browser
        self.last = 0.0  # when the newest "held" arrived
        self.events = 0
        self.clicks = []  # left clicks in the last poll: (x, y), each 0 to 1 across the picture

    @property
    def port(self):
        return self.sock.getsockname()[1]

    def poll(self, now):
        """Read every event that has arrived; return how many probe-key presses there were."""
        probes = 0
        self.clicks = []
        while True:
            try:
                data = self.sock.recv(4096)
            except BlockingIOError:
                break  # nothing more for now
            except ConnectionResetError:
                continue  # Windows reports an old failed send this way; not ours to care about
            try:
                event = json.loads(data)
            except ValueError:
                continue
            if not isinstance(event, dict):
                continue
            self.events += 1
            if event.get("held") is not None:
                self.held = {CODES[c] for c in event["held"] if c in CODES}
                self.last = now
            if event.get("type") == "keydown" and event.get("key") == PROBE_KEY:
                probes += 1
            if event.get("type") == "mousedown" and event.get("button") == 0:
                x, y = event.get("x"), event.get("y")
                if isinstance(x, (int, float)) and isinstance(y, (int, float)):
                    self.clicks.append((min(max(x, 0), 1), min(max(y, 0), 1)))
        if self.held and now - self.last > REMOTE_TIMEOUT:
            self.held = set()
        return probes

    def close(self):
        self.sock.close()


class Game:
    """The game state. update() moves things on; draw() paints a frame."""

    def __init__(self, seed=1):
        rng = random.Random(seed)  # same background every run
        self.orbs = [Orb(rng) for _ in range(12)]
        self.player = pygame.Rect(0, 0, PLAYER_SIZE, PLAYER_SIZE)
        self.player.center = (WIDTH // 2, HEIGHT // 2)
        self.px, self.py = float(self.player.x), float(self.player.y)
        self.time = 0.0
        self.frame = 0
        self.held = set()  # directions being held: "left", "right", "up", "down"
        self.marker = 0  # the latency marker's colour: 0 black, 1 white

    def update(self, dt):
        self.time += dt
        dx = ("right" in self.held) - ("left" in self.held)
        dy = ("down" in self.held) - ("up" in self.held)
        if dx and dy:  # same speed diagonally
            dx, dy = dx / math.sqrt(2), dy / math.sqrt(2)
        self.px = min(max(self.px + dx * PLAYER_SPEED * dt, 0), WIDTH - PLAYER_SIZE)
        self.py = min(max(self.py + dy * PLAYER_SPEED * dt, 0), HEIGHT - PLAYER_SIZE)
        self.player.topleft = (round(self.px), round(self.py))
        for orb in self.orbs:
            orb.update(dt)

    def draw(self, screen, font, fps):
        screen.fill(BACKGROUND)
        # A grid scrolling diagonally: fine detail that shows blocky compression.
        ox = int(self.time * GRID_SPEED[0]) % GRID_STEP
        oy = int(self.time * GRID_SPEED[1]) % GRID_STEP
        for x in range(ox - GRID_STEP, WIDTH, GRID_STEP):
            pygame.draw.line(screen, GRID, (x, 0), (x, HEIGHT))
        for y in range(oy - GRID_STEP, HEIGHT, GRID_STEP):
            pygame.draw.line(screen, GRID, (0, y), (WIDTH, y))
        # A sweeping hand, one turn every 4 seconds: shows stutter and dropped frames.
        cx, cy = WIDTH // 2, HEIGHT // 2
        angle = self.time * math.pi / 2
        end = (cx + 300 * math.cos(angle), cy + 300 * math.sin(angle))
        pygame.draw.line(screen, (70, 86, 130), (cx, cy), end, 6)
        for orb in self.orbs:
            pygame.draw.circle(screen, orb.color, (round(orb.x), round(orb.y)), orb.r)
        pygame.draw.rect(screen, PLAYER, self.player, border_radius=6)
        pygame.draw.rect(screen, PLAYER_EDGE, self.player, width=3, border_radius=6)
        # Bottom-left: the top-left has the latency marker, and the browser's
        # overlay covers the top-right.
        label = font.render(f"frame {self.frame:06d}   {fps:4.1f} fps", True, TEXT)
        screen.blit(label, (20, HEIGHT - label.get_height() - 14))
        # The latency marker goes last, so nothing ever covers it.
        pygame.draw.rect(screen, MARKER_COLORS[self.marker], (0, 0, MARKER_SIZE, MARKER_SIZE))
        self.frame += 1

    def move_player_to(self, x, y):
        """Centre the player on (x, y), each 0 to 1 across the screen."""
        self.px = min(max(x * WIDTH - PLAYER_SIZE / 2, 0), WIDTH - PLAYER_SIZE)
        self.py = min(max(y * HEIGHT - PLAYER_SIZE / 2, 0), HEIGHT - PLAYER_SIZE)
        self.player.topleft = (round(self.px), round(self.py))

    def flip_marker(self):
        self.marker = 1 - self.marker


def held_from_keyboard(pressed):
    """The directions held down on the keyboard."""
    return {d for d, keys in KEYS.items() if any(pressed[k] for k in keys)}


def make_window():
    if sys.platform == "win32":
        # Without this, Windows display scaling (125%, 150%) stretches the
        # window, and its size on screen is no longer 1280x720.
        import ctypes
        try:
            ctypes.windll.user32.SetProcessDPIAware()
        except (AttributeError, OSError):
            pass
    pygame.display.init()  # only what the game uses: no sound
    pygame.font.init()
    pygame.display.set_caption(TITLE)
    return pygame.display.set_mode((WIDTH, HEIGHT))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--frames", type=int, default=0, help="quit after this many frames (for tests)")
    parser.add_argument("--screenshot", help="save the last frame to this PNG file")
    parser.add_argument("--port", type=int, default=INPUT_ADDR[1], help="UDP port for input from the server")
    args = parser.parse_args(argv)

    try:
        remote = RemoteInput((INPUT_ADDR[0], args.port))
    except OSError as e:
        print(f"game: cannot listen for browser input on port {args.port} ({e}); "
              "is the game already running? Only the keyboard here works.", flush=True)
        remote = None
    screen = make_window()
    font = pygame.font.Font(None, 34)
    clock = pygame.time.Clock()
    game = Game()
    running = True
    while running:
        dt = min(clock.tick(FPS) / 1000, 0.1)  # no big jump after a pause, such as dragging the window
        for event in pygame.event.get():
            if event.type == pygame.QUIT or (event.type == pygame.KEYDOWN and event.key == pygame.K_ESCAPE):
                running = False
            elif event.type == pygame.KEYDOWN and event.key == pygame.K_p:
                game.flip_marker()
        game.held = held_from_keyboard(pygame.key.get_pressed())
        if remote:
            had_input = remote.events > 0
            for _ in range(remote.poll(time.monotonic())):
                game.flip_marker()
            if not had_input and remote.events:
                print("game: input is arriving from the browser", flush=True)
            game.held |= remote.held
            for x, y in remote.clicks:
                game.move_player_to(x, y)
        game.update(dt)
        game.draw(screen, font, clock.get_fps())
        pygame.display.flip()
        if args.frames and game.frame >= args.frames:
            running = False
    if args.screenshot:
        pygame.image.save(screen, args.screenshot)
    if remote:
        print(f"game: {remote.events} input events from the browser", flush=True)
        remote.close()
    pygame.quit()


if __name__ == "__main__":
    main()
