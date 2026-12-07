"""StreamLab test game: Glide, the window the server captures and streams.

A one-button flying game. A glider falls under gravity; each flap (Space,
ArrowUp, W or a left click) throws it upward. Walls with a gap scroll in from
the right: fly through the gaps for points, hit a wall or the floor and the
run starts again. The timing makes input delay easy to feel. When nobody has
flapped for a few seconds an autopilot flies, so the stream always shows the
same kind of motion (for the benchmarks). A frame counter in the corner tells
frames apart in the stream.

The browser's input arrives as JSON over UDP on 127.0.0.1:9000, from the
server's input relay. Pressing P (in the browser or here) flips the latency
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

os.environ.setdefault("PYGAME_HIDE_SUPPORT_PROMPT", "1")
import pygame  # noqa: E402

TITLE = "StreamLab Game"  # ffmpeg finds the window by this exact title
WIDTH, HEIGHT = 1280, 720
FPS = 60

BACKGROUND = (14, 18, 32)
GRID = (32, 40, 64)
TEXT = (230, 236, 245)
DIM_TEXT = (140, 152, 176)
GLIDER = (54, 214, 231)
GLIDER_EDGE = (255, 255, 255)
TRAIL = (54, 214, 231)
WALL = (106, 76, 147)
WALL_EDGE = (176, 140, 230)
WALL_CAP = (255, 146, 76)
CRASH = (255, 89, 94)

# The glider. Distances are pixels, times are seconds.
GLIDER_X = 320  # it stays at this x; the world moves past it
GLIDER_R = 18  # its size, for hitting things
GRAVITY = 2200  # pixels per second, per second
FLAP_SPEED = 600  # a flap sets the speed to this, upward
MAX_FALL = 900  # falling speed limit

# The walls.
SPEED = 280  # how fast the world scrolls left
WALL_W = 90
GAP = 230  # the opening's height
WALL_SPACING = 420  # from one wall's left edge to the next one's
GAP_MIN, GAP_MAX = 150, HEIGHT - 150  # where an opening's centre can be
GAP_SHIFT = 180  # an opening is at most this much higher or lower than the one before

CRASH_TIME = 1.0  # after a crash, the run starts again this much later
AUTOPILOT_AFTER = 5.0  # the autopilot flies after this long without a flap
GRID_STEP = 40

# Keys that flap, as the browser names them (KeyboardEvent.code), and here.
FLAP_CODES = {"Space", "ArrowUp", "KeyW"}
FLAP_KEYS = (pygame.K_SPACE, pygame.K_UP, pygame.K_w)

INPUT_ADDR = ("127.0.0.1", 9000)  # where the server's input relay sends the browser's input
PROBE_KEY = "KeyP"  # flips the latency marker
# Each browser message carries the page's flap count so far, so a lost
# message is made up for by the next one. A count far ahead of the last one
# seen (the game restarted while the page stayed open) gives at most this
# many flaps.
MAX_CATCH_UP = 3

MARKER_SIZE = 64  # the latency marker: a square in the top-left corner
MARKER_COLORS = ((0, 0, 0), (255, 255, 255))  # black, then white after a flip


class RemoteInput:
    """Input from the browser, arriving over UDP from the server.

    The input channel never resends, so the browser puts its running flap
    count in every message: if the key-down is lost, the key-up right after
    it brings the same count, and the flap still happens.
    """

    def __init__(self, addr=INPUT_ADDR):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(addr)
        self.sock.setblocking(False)  # the game never waits for input
        self.events = 0
        self.flaps_total = 0
        self.counts = {}  # page load (sid) -> the highest flap count seen

    @property
    def port(self):
        return self.sock.getsockname()[1]

    def poll(self):
        """Read every message that has arrived; return (probe-key presses, flaps)."""
        probes = flaps = 0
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
            if event.get("type") == "keydown" and event.get("key") == PROBE_KEY:
                probes += 1
            flaps += self._flaps(event)
        self.flaps_total += flaps
        return probes, flaps

    def _flaps(self, event):
        count = event.get("flaps")
        if count is None:  # a client that does not count: each press is a flap
            pressed = event.get("type") == "keydown" and event.get("key") in FLAP_CODES
            clicked = event.get("type") == "mousedown" and event.get("button") == 0
            return 1 if pressed or clicked else 0
        if not isinstance(count, int) or isinstance(count, bool):
            return 0
        sid = str(event.get("sid", ""))
        if sid not in self.counts:
            self.counts[sid] = max(count - 1, 0)  # a page seen for the first time: at most one flap
        new = count - self.counts[sid]
        if new <= 0:
            return 0
        self.counts[sid] = count
        return min(new, MAX_CATCH_UP)

    def close(self):
        self.sock.close()


class Wall:
    """A wall with an opening, centred at gap_y."""

    def __init__(self, x, gap_y):
        self.x = float(x)
        self.gap_y = gap_y
        self.passed = False

    @property
    def gap_top(self):
        return self.gap_y - GAP / 2

    @property
    def gap_bottom(self):
        return self.gap_y + GAP / 2


class Game:
    """The game state. update() moves things on; draw() paints a frame."""

    def __init__(self, seed=1):
        self.rng = random.Random(seed)  # the same walls every run
        self.time = 0.0
        self.frame = 0
        self.marker = 0  # the latency marker's colour: 0 black, 1 white
        self.last_flap = -math.inf  # when a person last flapped
        self.best = 0
        self.crashes = 0
        self.big_font = None
        self.reset()

    def reset(self):
        self.y = HEIGHT / 2
        self.vy = 0.0
        self.score = 0
        self.crashed_at = None
        self.trail = []  # where the glider was, for the streak behind it
        self.walls = []
        self.last_gap = HEIGHT / 2
        self.add_walls(WIDTH + 100)

    def add_walls(self, start):
        """Add walls from x = start until there is one beyond the right edge."""
        x = self.walls[-1].x + WALL_SPACING if self.walls else start
        while x < WIDTH + WALL_SPACING:
            lo = max(GAP_MIN, self.last_gap - GAP_SHIFT)
            hi = min(GAP_MAX, self.last_gap + GAP_SHIFT)
            self.last_gap = self.rng.uniform(lo, hi)
            self.walls.append(Wall(x, self.last_gap))
            x += WALL_SPACING

    @property
    def crashed(self):
        return self.crashed_at is not None

    @property
    def autopilot(self):
        return self.time - self.last_flap >= AUTOPILOT_AFTER

    def flap(self, person=True):
        if person:
            self.last_flap = self.time
        if not self.crashed:
            self.vy = -FLAP_SPEED

    def next_wall(self):
        """The first wall the glider has not got past yet."""
        for w in self.walls:
            if w.x + WALL_W > GLIDER_X - GLIDER_R:
                return w
        return None

    def fly_by_itself(self):
        # Flap whenever it is falling and below the middle of the next opening.
        w = self.next_wall()
        target = w.gap_y if w else HEIGHT / 2
        if self.vy > 0 and self.y > target + 20:
            self.flap(person=False)

    def update(self, dt):
        self.time += dt
        if self.crashed:
            if self.time - self.crashed_at >= CRASH_TIME:
                self.reset()
            return
        if self.autopilot:
            self.fly_by_itself()
        self.vy = min(self.vy + GRAVITY * dt, MAX_FALL)
        self.y += self.vy * dt
        if self.y < GLIDER_R:  # the ceiling stops it, without a crash
            self.y, self.vy = GLIDER_R, max(self.vy, 0)
        step = SPEED * dt
        for w in self.walls:
            w.x -= step
        self.walls = [w for w in self.walls if w.x + WALL_W > 0]
        self.add_walls(WIDTH)
        self.trail = [(x - step, y) for x, y in self.trail[-13:]] + [(GLIDER_X, self.y)]
        for w in self.walls:
            if not w.passed and w.x + WALL_W < GLIDER_X - GLIDER_R:
                w.passed = True
                self.score += 1
                self.best = max(self.best, self.score)
        if self.y + GLIDER_R >= HEIGHT or any(self.hits(w) for w in self.walls):
            self.crashed_at = self.time
            self.crashes += 1

    def hits(self, w):
        if GLIDER_X + GLIDER_R <= w.x or GLIDER_X - GLIDER_R >= w.x + WALL_W:
            return False
        return self.y - GLIDER_R < w.gap_top or self.y + GLIDER_R > w.gap_bottom

    def draw(self, screen, font, fps):
        if self.big_font is None:
            self.big_font = pygame.font.Font(None, 96)
        screen.fill(BACKGROUND)
        # A grid scrolling at half the walls' speed: fine detail that shows
        # blocky compression, and depth.
        ox = -int(self.time * SPEED / 2) % GRID_STEP
        for x in range(ox, WIDTH, GRID_STEP):
            pygame.draw.line(screen, GRID, (x, 0), (x, HEIGHT))
        for y in range(0, HEIGHT, GRID_STEP):
            pygame.draw.line(screen, GRID, (0, y), (WIDTH, y))
        for w in self.walls:
            x = round(w.x)
            top = pygame.Rect(x, -10, WALL_W, round(w.gap_top) + 10)
            bottom = pygame.Rect(x, round(w.gap_bottom), WALL_W, HEIGHT - round(w.gap_bottom) + 10)
            for r in (top, bottom):
                pygame.draw.rect(screen, WALL, r, border_radius=8)
                pygame.draw.rect(screen, WALL_EDGE, r, width=3, border_radius=8)
            pygame.draw.rect(screen, WALL_CAP, (x - 6, round(w.gap_top) - 10, WALL_W + 12, 10), border_radius=4)
            pygame.draw.rect(screen, WALL_CAP, (x - 6, round(w.gap_bottom), WALL_W + 12, 10), border_radius=4)
        # The streak behind the glider.
        n = len(self.trail)
        for i, (x, y) in enumerate(self.trail[:-1]):
            k = (i + 1) / n
            color = [round(b + (t - b) * k * 0.6) for b, t in zip(BACKGROUND, TRAIL)]
            pygame.draw.circle(screen, color, (round(x), round(y)), max(2, round(GLIDER_R * 0.55 * k)))
        self.draw_glider(screen)
        if self.crashed:
            t = self.time - self.crashed_at
            pygame.draw.circle(screen, CRASH, (GLIDER_X, round(self.y)), round(GLIDER_R + 120 * t), width=4)
        score = self.big_font.render(str(self.score), True, TEXT)
        screen.blit(score, ((WIDTH - score.get_width()) // 2, 24))
        # Bottom-left: the top-left has the latency marker, and the browser's
        # overlay covers the top-right.
        label = font.render(f"frame {self.frame:06d}   {fps:4.1f} fps", True, TEXT)
        screen.blit(label, (20, HEIGHT - label.get_height() - 14))
        status = "autopilot: press Space to play" if self.autopilot else f"best {self.best}"
        note = font.render(status, True, DIM_TEXT)
        screen.blit(note, (WIDTH - note.get_width() - 20, HEIGHT - note.get_height() - 14))
        # The latency marker goes last, so nothing ever covers it.
        pygame.draw.rect(screen, MARKER_COLORS[self.marker], (0, 0, MARKER_SIZE, MARKER_SIZE))
        self.frame += 1

    def draw_glider(self, screen):
        # A dart pointing where it is going: up when rising, down when falling.
        angle = math.radians(max(-35, min(50, self.vy / MAX_FALL * 50)))
        shape = [(26, 0), (-16, -15), (-7, 0), (-16, 15)]
        c, s = math.cos(angle), math.sin(angle)
        points = [(GLIDER_X + x * c - y * s, self.y + x * s + y * c) for x, y in shape]
        pygame.draw.polygon(screen, GLIDER, points)
        pygame.draw.polygon(screen, GLIDER_EDGE, points, width=2)

    def flip_marker(self):
        self.marker = 1 - self.marker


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
            elif event.type == pygame.KEYDOWN and event.key in FLAP_KEYS:
                game.flap()
            elif event.type == pygame.MOUSEBUTTONDOWN and event.button == 1:
                game.flap()
        if remote:
            had_input = remote.events > 0
            probes, flaps = remote.poll()
            for _ in range(probes):
                game.flip_marker()
            if flaps:
                game.flap()  # several in one frame are one flap
            if not had_input and remote.events:
                print("game: input is arriving from the browser", flush=True)
        game.update(dt)
        game.draw(screen, font, clock.get_fps())
        pygame.display.flip()
        if args.frames and game.frame >= args.frames:
            running = False
    if args.screenshot:
        pygame.image.save(screen, args.screenshot)
    if remote:
        print(f"game: {remote.events} input events and {remote.flaps_total} flaps from the browser; "
              f"best score {game.best}", flush=True)
        remote.close()
    pygame.quit()


if __name__ == "__main__":
    main()
