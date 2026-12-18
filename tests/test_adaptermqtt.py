"""
Tests for the MQTT adapter.

The broker is replaced by a fake that records published topics/payloads, so no
MQTT server is needed.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

from akkudoktoreos.adapter.mqtt import (
    MQTTAdapter,
    MQTTAdapterCommonSettings,
    discovery_config,
    sanitize_key,
    state_payload,
)
from akkudoktoreos.core.emplan import FRBCInstruction
from akkudoktoreos.core.ems import EnergyManagementStage
from akkudoktoreos.core.pydantic import PydanticDateTimeDataFrame
from akkudoktoreos.optimization.optimization import OptimizationSolution
from akkudoktoreos.utils.datetimeutil import to_datetime


class FakeBroker:
    """Records everything the adapter publishes."""

    def __init__(self) -> None:
        self.published: list[tuple[str, dict | str]] = []
        self.availability_topic = "eos/availability"

    def client(self):
        return object()

    def publish(self, topic: str, payload, retain: bool = True) -> bool:
        self.published.append((topic, payload))
        return True

    def states(self) -> dict[str, dict]:
        """Map sensor state topics to their decoded JSON payload."""
        return {
            topic: payload
            for topic, payload in self.published
            if topic.endswith("/state") and isinstance(payload, dict)
        }

    def topics(self) -> list[str]:
        return [topic for topic, _ in self.published]


def make_solution() -> OptimizationSolution:
    # 48 hourly slots from midnight today: always covers today, tomorrow and the future.
    index = pd.date_range(
        start=pd.Timestamp.now(tz="UTC").normalize(), periods=48, freq="1h", tz="UTC"
    )
    solution_df = pd.DataFrame(
        {
            "load_energy_wh": [500.0 + 100 * i for i in range(48)],
            "grid_consumption_energy_wh": [100.0 if i % 4 == 0 else 0.0 for i in range(48)],
            "grid_feedin_energy_wh": [300.0 if i % 4 == 1 else 0.0 for i in range(48)],
            "costs_amt": [0.3 if i % 4 == 0 else 0.0 for i in range(48)],
            "revenue_amt": [0.2 if i % 4 == 1 else 0.0 for i in range(48)],
            "losses_energy_wh": [10.0] * 48,
            "battery1_soc_factor": [min(0.4 + 0.01 * i, 1.0) for i in range(48)],
            "ev1_soc_factor": [0.2 + 0.005 * i for i in range(48)],
            "ev1_energy_wh": [1000.0 if i % 4 == 2 else 0.0 for i in range(48)],
        },
        index=index,
    )
    prediction_df = pd.DataFrame(
        {
            "pvforecast_ac_energy_wh": [100.0 * (i % 4) for i in range(48)],
            "loadforecast_energy_wh": [500.0] * 48,
            "elec_price_amt_kwh": [0.3, 0.25, 0.2, 0.35] * 12,
        },
        index=index,
    )
    now = to_datetime()
    return OptimizationSolution(
        id="test-solution",
        generated_at=now,
        valid_from=now,
        valid_until=now.add(hours=4),
        total_losses_energy_wh=40.0,
        total_revenues_amt=0.5,
        total_costs_amt=0.9,
        fitness_score={12.5},
        prediction=PydanticDateTimeDataFrame.from_dataframe(prediction_df),
        solution=PydanticDateTimeDataFrame.from_dataframe(solution_df),
    )


@pytest.fixture
def mock_ems() -> MagicMock:
    m = MagicMock()
    m.stage.return_value = EnergyManagementStage.CONTROL_DISPATCH
    m.plan.return_value.get_active_instructions.return_value = []
    m.optimization_solution.return_value = None
    return m


@pytest.fixture
def adapter(config_eos, mock_ems: MagicMock) -> MQTTAdapter:
    config_eos.set_nested_value("adapter/provider", ["MQTT"])

    ad = MQTTAdapter()
    ad.update_datetime = None
    object.__setattr__(ad, "ems", mock_ems)
    ad._broker = FakeBroker()
    return ad


class TestSettings:
    def test_defaults(self):
        settings = MQTTAdapterCommonSettings()
        assert settings.broker_host is None
        assert settings.broker_port == 1883
        assert settings.discovery_prefix == "homeassistant"
        assert settings.topic_prefix == "eos"

    def test_invalid_port(self):
        with pytest.raises(Exception):
            MQTTAdapterCommonSettings(broker_port=70000)

    def test_invalid_prefix_wildcard(self):
        with pytest.raises(Exception):
            MQTTAdapterCommonSettings(topic_prefix="eos/+/x")

    def test_prefix_normalized(self):
        settings = MQTTAdapterCommonSettings(topic_prefix="/eos/")
        assert settings.topic_prefix == "eos"


class TestHelpers:
    def test_sanitize_key(self):
        assert sanitize_key("battery1-soc-factor") == "battery1_soc_factor"
        assert sanitize_key("sensor.Home_Power") == "sensor_home_power"

    def test_state_payload_rounds(self):
        payload = state_payload(1.23456789, {"ts": "2026-12-18"})
        assert payload == {"value": 1.2346, "ts": "2026-12-18"}

    def test_discovery_config(self):
        settings = MQTTAdapterCommonSettings()
        topic, config = discovery_config(
            settings, "sol_load_energy_wh", "Solution load", "energy", "Wh"
        )
        assert topic == "homeassistant/sensor/eos_sol_load_energy_wh/config"
        assert config["unique_id"] == "eos_sol_load_energy_wh"
        assert config["state_topic"] == "eos/sensor/sol_load_energy_wh/state"
        assert config["device_class"] == "energy"
        assert config["unit_of_measurement"] == "Wh"
        assert config["device"]["identifiers"] == ["akkudoktoreos_eos"]


class TestProvider:
    def test_provider_id(self, adapter: MQTTAdapter):
        assert adapter.provider_id() == "MQTT"

    def test_enabled(self, adapter: MQTTAdapter):
        adapter.config.adapter.provider = ["MQTT"]
        assert adapter.enabled() is True
        adapter.config.adapter.provider = ["HomeAssistant"]
        assert adapter.enabled() is False


class TestControlDispatch:
    def test_publishes_solution_and_plans(self, adapter: MQTTAdapter, mock_ems: MagicMock):
        mock_ems.optimization_solution.return_value = make_solution()
        mock_ems.plan.return_value.get_active_instructions.return_value = [
            FRBCInstruction(
                resource_id="battery1",
                actuator_id="battery1",
                execution_time=to_datetime(),
                operation_mode_id="charge",
                operation_mode_factor=0.75,
            )
        ]

        import asyncio

        asyncio.run(adapter.update_data(force_enable=True))

        states = adapter._broker.states()

        # Status
        assert states["eos/sensor/status/state"]["value"] == "CONTROL_DISPATCH"
        assert states["eos/sensor/solution_total_costs_amt/state"]["value"] == 0.9

        # SOC factor published as percent
        soc = states["eos/sensor/sol_battery1_soc_factor/state"]
        assert 40.0 <= soc["value"] <= 70.0

        # Grid plan: import positive, feed-in negative, W scale (1h slots -> W == Wh)
        grid_plan = json.loads(states["eos/sensor/grid_plan/state"]["value"])
        assert list(grid_plan.values())[1] == -300.0

        # SOC plan contains both devices
        soc_plan = json.loads(states["eos/sensor/soc_plan/state"]["value"])
        assert set(soc_plan) == {"battery1", "ev1"}

        # Instruction
        instruction = states["eos/sensor/instruction_battery1/state"]
        assert instruction["value"] == "charge"
        assert instruction["operation_mode_factor"] == 0.75

        # Prediction summary — price_next is the first slot at/after now (time-dependent)
        index = pd.date_range(
            start=pd.Timestamp.now(tz="UTC").normalize(), periods=48, freq="1h", tz="UTC"
        )
        prices = [0.3, 0.25, 0.2, 0.35] * 12
        now = pd.Timestamp.now(tz="UTC")
        future_prices = [p for slot, p in zip(index, prices) if slot >= now]
        assert states["eos/sensor/price_next_amt_kwh/state"]["value"] == future_prices[0]
        # 24 slots today, pattern sums to 600 Wh per 4 h -> 3600 Wh
        assert states["eos/sensor/pv_forecast_today_energy_wh/state"]["value"] == 3600.0

        # Every state topic has a discovery config published before it
        topics = adapter._broker.topics()
        for topic in states:
            config_topic = topic.replace("/state", "/config").replace(
                "eos/sensor/", "homeassistant/sensor/eos_"
            )
            assert config_topic in topics
            assert topics.index(config_topic) < topics.index(topic)

    def test_no_solution_only_status(self, adapter: MQTTAdapter, mock_ems: MagicMock):
        import asyncio

        asyncio.run(adapter.update_data(force_enable=True))
        states = adapter._broker.states()
        assert states["eos/sensor/status/state"]["value"] == "CONTROL_DISPATCH"
        assert "eos/sensor/soc_plan/state" not in states


class TestDataAcquisition:
    def test_publishes_measurements(self, adapter: MQTTAdapter, mock_ems: MagicMock):
        mock_ems.stage.return_value = EnergyManagementStage.DATA_ACQUISITION
        record = SimpleNamespace(
            date_time="2026-12-18T10:00:00+01:00",
            **{"battery1-soc-factor": 0.42, "sensor.home_power": 1234.5},
        )
        measurement = SimpleNamespace(
            record_keys=["battery1-soc-factor", "sensor.home_power"], records=[record]
        )
        object.__setattr__(adapter, "measurement", measurement)

        import asyncio

        asyncio.run(adapter.update_data(force_enable=True))

        states = adapter._broker.states()
        assert states["eos/sensor/meas_battery1_soc_factor/state"]["value"] == 42.0
        assert states["eos/sensor/meas_sensor_home_power/state"]["value"] == 1234.5

    def test_broker_unreachable_is_survivable(self, adapter: MQTTAdapter):
        class DeadBroker(FakeBroker):
            def client(self):
                return None

        adapter._broker = DeadBroker()
        import asyncio

        asyncio.run(adapter.update_data(force_enable=True))
        assert adapter.update_datetime is None
