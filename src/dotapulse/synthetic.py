"""Hand-authored pipeline fixture, NEVER a recorded game or evaluation dataset."""

import hashlib

from .contracts import utcnow

STARTER_DEMO_ID = "50ba1ad1-5806-44ec-88f9-aa9cc6ec4aca"
STARTER_PATCH = "61"
STARTER_SCORES = (
    (0, 0), (1, 0), (1, 2), (2, 4), (3, 6), (4, 7),
    (6, 7), (9, 8), (12, 9), (14, 10), (17, 11), (20, 12),
)


def demo_frame(job_id, frame):
    identity = str(int(hashlib.sha256(job_id.encode()).hexdigest()[:12], 16))
    radiant, dire = STARTER_SCORES[frame] if job_id == STARTER_DEMO_ID else (frame // 2, frame // 3)
    return {
        "match_id": identity,
        "lobby_id": identity,
        "last_update_time": int(utcnow().timestamp()),
        "game_time": frame * 60,
        "game_mode": 22,
        "lobby_type": 7,
        "radiant_score": radiant,
        "dire_score": dire,
        "radiant_lead": frame * 120 - 300,
        "delay": 0,
        "players": [
            {"hero_id": h, "team": i // 5, "team_slot": i % 5 + 1}
            for i, h in enumerate([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
        ],
    }
