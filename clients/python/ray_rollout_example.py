"""Ray rollout workers push trajectories into the replicated buffer; a learner samples prioritized batches.

    pip install -r clients/python/requirements.txt
    REPLAY_URLS=http://rb-api REPLAY_TOKEN=<AUTH_TOKEN> python clients/python/ray_rollout_example.py
"""
import os
import pickle
import random

import ray

from replay_client import ReplayClient

URLS = [u for u in os.environ.get("REPLAY_URLS", "http://localhost:8080").split(",") if u]
TOKEN = os.environ.get("REPLAY_TOKEN") or None


@ray.remote
def rollout_worker(worker_id: int, n: int) -> int:
    client = ReplayClient(URLS, token=TOKEN)
    for step in range(n):
        traj = {"worker": worker_id, "step": step, "obs": [random.random() for _ in range(256)], "reward": random.random()}
        client.push(pickle.dumps(traj), priority=traj["reward"] + 1e-3)  # priority = reward, standing in for |TD-error|
    return n


if __name__ == "__main__":
    ray.init()
    ray.get([rollout_worker.remote(w, 500) for w in range(8)])
    batch = ReplayClient(URLS, token=TOKEN).sample(64, "prioritized")
    print("sampled", len(batch), "trajectories; mean reward", sum(pickle.loads(d)["reward"] for _, _, d in batch) / len(batch))
