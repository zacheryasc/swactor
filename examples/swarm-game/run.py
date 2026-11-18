# /// script
# requires-python = ">=3.11"
# dependencies = ["mpe2==1.1.1", "tinygrad==0.12.0"]
# ///
"""Run one cooperative three-agent game with a single shared, untrained policy.

    uv run --script examples/swarm-game/run.py

No Swactor, training, saved checkpoints, or separate model per agent. The three
observations are one tinygrad batch; the resulting actions advance the game.
"""

import numpy as np
from mpe2 import simple_spread_v3
from tinygrad import Tensor, nn


class Policy:
    def __init__(self, observation_size, action_count):
        self.hidden = nn.Linear(observation_size, 64)
        self.output = nn.Linear(64, action_count)

    def __call__(self, observations):
        return self.output(self.hidden(observations).relu())


def coverage(world):
    # Total distance from each landmark to its nearest agent; lower is better.
    return sum(min(np.linalg.norm(landmark.state.p_pos - agent.state.p_pos)
                   for agent in world.agents) for landmark in world.landmarks)


def main():
    env = simple_spread_v3.parallel_env(N=3, max_cycles=50, continuous_actions=False)
    try:
        observations, _ = env.reset(seed=7)
        Tensor.manual_seed(7)
        agent = env.agents[0]
        policy = Policy(len(observations[agent]), int(env.action_space(agent).n))
        start_coverage = coverage(env.unwrapped.world)
        returns = {agent: 0.0 for agent in env.agents}

        steps = 0
        while env.agents:
            agents = list(env.agents)
            batch = np.stack([observations[agent] for agent in agents]).astype(np.float32)
            actions = policy(Tensor(batch)).numpy().argmax(axis=1)
            observations, rewards, _, _, _ = env.step(
                {agent: int(action) for agent, action in zip(agents, actions)}
            )
            for agent, reward in rewards.items():
                returns[agent] += reward
            steps += 1

        print(f"simple_spread: {len(returns)} agents, {steps} steps, 1 batched policy")
        print(f"landmark distance: {start_coverage:.3f} -> {coverage(env.unwrapped.world):.3f}")
        print("episode returns:", {agent: round(value, 2) for agent, value in returns.items()})
    finally:
        env.close()


if __name__ == "__main__":
    main()
