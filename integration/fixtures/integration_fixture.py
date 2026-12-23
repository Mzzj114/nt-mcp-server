"""Simulation-only NetworkTables fixture for NT MCP integration tests.

The fixture is installed from ``robotInit`` through ``install_integration_fixture``.
It does nothing on a real robot and never publishes outside simulation. The
periodic callback is registered with ``addPeriodic``, so it also runs while the
robot is disabled.

Phase B paired-measurement signals are opt-in through environment variables:

``NT_INTEGRATION_MEASURE_PREFIX``
    Neutral topic prefix, for example ``/Telemetry/Joint``. When unset, no
    paired-measurement topics are published.
``NT_INTEGRATION_MEASURE_VALUE``
    Stationary joint angle in degrees. Defaults to ``25.0``.
``NT_INTEGRATION_FAULT_OFFSET``
    Offset added to one measurement channel, in degrees. Defaults to ``0.0``.
``NT_INTEGRATION_FAULT_CHANNEL``
    ``A`` or ``B``; defaults to ``B``.

The paired topics are ``<prefix>/ChannelA``, ``<prefix>/ChannelB``, and
``<prefix>/Reference``, all doubles in degrees.
"""

from __future__ import annotations

import math
import os
import time

import ntcore
import wpilib
from wpimath.geometry import Pose2d, Rotation2d

PREFIX = "/IntegrationTest"
COUNTER = f"{PREFIX}/Counter"
SINE = f"{PREFIX}/Sine"
TOGGLE = f"{PREFIX}/Toggle"
STRING = f"{PREFIX}/String"
ARRAY = f"{PREFIX}/Array"
INPUT = f"{PREFIX}/Input"
ECHO = f"{PREFIX}/Echo"
POSE = f"{PREFIX}/Pose"
POSES = f"{PREFIX}/Poses"

PERIOD_SECONDS = 0.1


class IntegrationFixture:
    """Publish the documented deterministic fixture topics at 10 Hz."""

    def __init__(self, *, nt_instance: ntcore.NetworkTableInstance | None = None) -> None:
        if not wpilib.RobotBase.isSimulation():
            raise RuntimeError("IntegrationFixture must only run in simulation")
        self._inst = (
            nt_instance
            if nt_instance is not None
            else ntcore.NetworkTableInstance.getDefault()
        )
        self._started = time.monotonic()
        self._tick = 0

        self._counter_pub = self._inst.getIntegerTopic(COUNTER).publish()
        self._sine_pub = self._inst.getDoubleTopic(SINE).publish()
        self._toggle_pub = self._inst.getBooleanTopic(TOGGLE).publish()
        self._string_pub = self._inst.getStringTopic(STRING).publish()
        self._array_pub = self._inst.getIntegerArrayTopic(ARRAY).publish()

        self._input_pub = self._inst.getIntegerTopic(INPUT).publish()
        self._input_sub = self._inst.getIntegerTopic(INPUT).subscribe(0)
        self._echo_pub = self._inst.getIntegerTopic(ECHO).publish()
        self._last_observed_input = 0
        self._pending_echo: int | None = None

        self._pose_pub = self._inst.getStructTopic(POSE, Pose2d).publish()
        self._poses_pub = self._inst.getStructArrayTopic(POSES, Pose2d).publish()
        pose = Pose2d(1.0, 2.0, Rotation2d(0.0))

        # Initial state. Input is written exactly once by the robot; later
        # client updates are only observed and echoed on a subsequent loop.
        self._counter_pub.set(0)
        self._sine_pub.set(0.0)
        self._toggle_pub.set(False)
        self._string_pub.set("NT ✓")
        self._array_pub.set([1, 2, 3])
        self._input_pub.set(0)
        self._echo_pub.set(0)
        self._pose_pub.set(pose)
        self._poses_pub.set([pose, pose])

        self._measure_pubs: dict[str, ntcore.DoublePublisher] = {}
        measure_prefix = os.environ.get("NT_INTEGRATION_MEASURE_PREFIX", "").strip("/")
        if measure_prefix:
            value = float(os.environ.get("NT_INTEGRATION_MEASURE_VALUE", "25.0"))
            offset = float(os.environ.get("NT_INTEGRATION_FAULT_OFFSET", "0.0"))
            channel = os.environ.get("NT_INTEGRATION_FAULT_CHANNEL", "B").strip().upper()
            if channel not in ("A", "B"):
                raise ValueError("NT_INTEGRATION_FAULT_CHANNEL must be A or B")
            measurements = {
                "ChannelA": value + (offset if channel == "A" else 0.0),
                "ChannelB": value + (offset if channel == "B" else 0.0),
                "Reference": value,
            }
            for name, measurement in measurements.items():
                topic = f"/{measure_prefix}/{name}"
                publisher = self._inst.getDoubleTopic(topic).publish()
                publisher.set(measurement)
                self._measure_pubs[name] = publisher

    def periodic(self) -> None:
        """Advance the deterministic signals and service Input/Echo."""
        self._tick += 1
        elapsed = time.monotonic() - self._started

        self._counter_pub.set(self._tick)
        self._sine_pub.set(math.sin(math.pi * elapsed))
        self._toggle_pub.set((self._tick // 10) % 2 == 1)

        # Echo a value observed on an earlier loop, never the same loop's write.
        observed = self._input_sub.get()
        if self._pending_echo is not None:
            self._echo_pub.set(self._pending_echo)
            self._pending_echo = None
        if observed != self._last_observed_input:
            self._last_observed_input = observed
            self._pending_echo = observed


def install_integration_fixture(robot: object) -> IntegrationFixture | None:
    """Install the fixture on a simulated robot; return None on real hardware."""
    if not wpilib.RobotBase.isSimulation():
        return None
    fixture = IntegrationFixture()
    robot.addPeriodic(fixture.periodic, PERIOD_SECONDS)
    return fixture
