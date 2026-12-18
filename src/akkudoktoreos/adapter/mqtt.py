"""MQTT adapter.

Publishes all EOS data (status, optimization solution, device instructions, plan
series, predictions and measurements) to an MQTT broker using Home Assistant
MQTT discovery, so every value shows up as a Home Assistant sensor.

In a Home Assistant add-on the broker connection is taken from the Supervisor
(``GET /services/mqtt`` over the Supervisor Unix socket, no token over TCP).
Outside of the add-on the broker can be configured explicitly.
"""

import http.client
import json
import os
import re
import socket
import time
from typing import Any, Optional

import pandas as pd
import paho.mqtt.client as mqtt
from loguru import logger
from pydantic import Field, PrivateAttr, field_validator

from akkudoktoreos.adapter.adapterabc import AdapterProvider
from akkudoktoreos.config.configabc import SettingsBaseModel
from akkudoktoreos.core.emplan import DDBCInstruction, FRBCInstruction
from akkudoktoreos.core.ems import EnergyManagementStage
from akkudoktoreos.utils.datetimeutil import to_datetime

# Supervisor Unix socket inside an add-on container (no token, no TCP).
SUPERVISOR_SOCKET_DEFAULT = "/run/supervisor/api/supervisor.sock"

DEVICE_INFO = {
    "identifiers": ["akkudoktoreos_eos"],
    "name": "Akkudoktor EOS",
    "manufacturer": "Akkudoktor",
    "model": "EOS",
}


def eos_version() -> Optional[str]:
    """Version string of the running EOS build, if known."""
    version = os.environ.get("EOS_BUILD_VERSION")
    if version and version != "dev":
        return version
    try:
        from importlib.metadata import version as _version

        try:
            return _version("akkudoktor-eos")
        except Exception:
            return _version("akkudoktoreos")
    except Exception:
        return None


def sanitize_key(key: str) -> str:
    """Turn an EOS key into a safe MQTT/HA object-id fragment."""
    return re.sub(r"[^a-z0-9_]", "_", key.lower()).strip("_")


class MQTTAdapterCommonSettings(SettingsBaseModel):
    """Common settings for the MQTT adapter."""

    broker_host: Optional[str] = Field(
        default=None,
        json_schema_extra={
            "description": (
                "MQTT broker host. Leave empty inside the Home Assistant add-on to take "
                "the broker from the Supervisor (recommended). Set it to run EOS standalone."
            ),
            "examples": ["192.168.1.10", "core-mosquitto"],
        },
    )

    broker_port: Optional[int] = Field(
        default=1883,
        json_schema_extra={"description": "MQTT broker port. Defaults to 1883."},
    )

    broker_username: Optional[str] = Field(
        default=None,
        json_schema_extra={"description": "MQTT broker username (standalone setups only)."},
    )

    broker_password: Optional[str] = Field(
        default=None,
        json_schema_extra={"description": "MQTT broker password (standalone setups only)."},
    )

    discovery_prefix: str = Field(
        default="homeassistant",
        json_schema_extra={
            "description": "Home Assistant MQTT discovery prefix. Defaults to 'homeassistant'."
        },
    )

    topic_prefix: str = Field(
        default="eos",
        json_schema_extra={"description": "MQTT topic prefix for all EOS topics."},
    )

    publish_solution: bool = Field(
        default=True,
        json_schema_extra={
            "description": "Publish the current optimization solution values and totals."
        },
    )

    publish_instructions: bool = Field(
        default=True,
        json_schema_extra={"description": "Publish the active device instructions."},
    )

    publish_measurements: bool = Field(
        default=True,
        json_schema_extra={"description": "Publish the latest measurement values."},
    )

    publish_predictions: bool = Field(
        default=True,
        json_schema_extra={"description": "Publish prediction summaries (PV, load, price)."},
    )

    publish_plan_series: bool = Field(
        default=True,
        json_schema_extra={
            "description": (
                "Publish the whole plan of the next slots as JSON string sensors "
                "(SOC, grid, load, PV, price, cost)."
            )
        },
    )

    @field_validator("broker_port")
    @classmethod
    def validate_broker_port(cls, value: Optional[int]) -> Optional[int]:
        if value is not None and not (1 <= value <= 65535):
            raise ValueError("Broker port must be between 1 and 65535.")
        return value

    @field_validator("discovery_prefix", "topic_prefix")
    @classmethod
    def validate_prefix(cls, value: str) -> str:
        value = value.strip().strip("/")
        if not value:
            raise ValueError("Prefix must not be empty.")
        if any(c in value for c in "+#"):
            raise ValueError("Prefix must not contain MQTT wildcards.")
        return value


def _supervisor_mqtt_settings() -> Optional[dict[str, Any]]:
    """Read broker connection data from the Supervisor via its Unix socket.

    Returns a dict with host/port/username/password, or None when not running
    inside an add-on container. The socket needs no token; using the Supervisor
    API over TCP with the token is deprecated and triggers a repair issue.
    """
    sock_path = os.environ.get("SUPERVISOR_SOCKET") or SUPERVISOR_SOCKET_DEFAULT
    if not os.path.exists(sock_path):
        return None

    class UnixHTTPConnection(http.client.HTTPConnection):
        def __init__(self, path: str):
            super().__init__("localhost", timeout=5)
            self._unix_path = path

        def connect(self) -> None:
            self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self.sock.settimeout(self.timeout)
            self.sock.connect(self._unix_path)

    try:
        conn = UnixHTTPConnection(sock_path)
        conn.request("GET", "/services/mqtt")
        response = conn.getresponse()
        body = json.loads(response.read().decode("utf-8"))
        conn.close()
        if body.get("result") == "ok" and isinstance(body.get("data"), dict):
            return body["data"]
        logger.warning(f"Supervisor returned no MQTT service: {body.get('message')}")
    except Exception as e:
        logger.warning(f"Could not read MQTT settings from Supervisor socket: {e}")
    return None


class _Broker:
    """Small wrapper around the paho client with lazy connect and reconnect backoff."""

    def __init__(self, settings: MQTTAdapterCommonSettings):
        self._settings = settings
        self._client: Optional[mqtt.Client] = None
        self._last_attempt: float = 0.0
        self._backoff_s: float = 30.0
        self.availability_topic = f"{settings.topic_prefix}/availability"

    def _resolve(self) -> Optional[dict[str, Any]]:
        settings = self._settings
        if settings.broker_host:
            return {
                "host": settings.broker_host,
                "port": settings.broker_port or 1883,
                "username": settings.broker_username,
                "password": settings.broker_password,
            }
        data = _supervisor_mqtt_settings()
        if data and data.get("host"):
            return {
                "host": data["host"],
                "port": int(data.get("port") or 1883),
                "username": data.get("username"),
                "password": data.get("password"),
            }
        return None

    def client(self) -> Optional[mqtt.Client]:
        """Return a connected client, or None when no broker is reachable."""
        if self._client is not None and self._client.is_connected():
            return self._client
        now = time.monotonic()
        if now - self._last_attempt < self._backoff_s:
            return None
        self._last_attempt = now
        connection = self._resolve()
        if connection is None:
            logger.error(
                "MQTT adapter: no broker configured and no Supervisor MQTT service found - "
                "set adapter/mqtt/broker_host or run inside the Home Assistant add-on."
            )
            return None
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id="akkudoktoreos",
            protocol=mqtt.MQTTv311,
        )
        if connection.get("username"):
            client.username_pw_set(connection["username"], connection.get("password"))
        client.will_set(self.availability_topic, "offline", qos=1, retain=True)
        try:
            client.connect(connection["host"], connection["port"], keepalive=60)
            client.loop_start()
        except Exception as e:
            logger.warning(
                f"MQTT adapter: cannot connect to broker "
                f"{connection['host']}:{connection['port']}: {e}"
            )
            try:
                client.disconnect()
            except Exception:
                pass
            return None
        self._client = client
        client.publish(self.availability_topic, "online", qos=1, retain=True)
        logger.info(f"MQTT adapter: connected to broker {connection['host']}:{connection['port']}")
        return client

    def publish(self, topic: str, payload: Any, retain: bool = True) -> bool:
        client = self.client()
        if client is None:
            return False
        if not isinstance(payload, (str, bytes, bytearray)):
            payload = json.dumps(payload, ensure_ascii=False, default=str)
        result = client.publish(topic, payload, qos=1, retain=retain)
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            logger.warning(f"MQTT adapter: publish to '{topic}' failed with rc={result.rc}")
            return False
        return True

    def disconnect(self) -> None:
        if self._client is not None:
            try:
                self._client.publish(self.availability_topic, "offline", qos=1, retain=True)
                self._client.loop_stop()
                self._client.disconnect()
            except Exception:
                pass
            self._client = None


def _round(value: Any) -> Any:
    if isinstance(value, float):
        return round(value, 4)
    return value


def state_payload(value: Any, attributes: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """Build the JSON state payload: value plus optional extra attributes."""
    payload: dict[str, Any] = {"value": _round(value)}
    if attributes:
        for key, attr in attributes.items():
            payload[key] = _round(attr)
    return payload


def discovery_config(
    settings: MQTTAdapterCommonSettings,
    key: str,
    friendly_name: str,
    device_class: Optional[str] = None,
    unit: Optional[str] = None,
    state_class: Optional[str] = None,
    icon: Optional[str] = None,
) -> tuple[str, dict[str, Any]]:
    """Build the Home Assistant MQTT discovery config for one EOS sensor."""
    object_id = f"eos_{key}"
    config = {
        "name": friendly_name,
        "unique_id": object_id,
        "state_topic": f"{settings.topic_prefix}/sensor/{key}/state",
        "value_template": "{{ value_json.value }}",
        "json_attributes_topic": f"{settings.topic_prefix}/sensor/{key}/state",
        "availability_topic": f"{settings.topic_prefix}/availability",
        "device": {**DEVICE_INFO, "sw_version": eos_version()},
    }
    if device_class:
        config["device_class"] = device_class
    if unit:
        config["unit_of_measurement"] = unit
    if state_class:
        config["state_class"] = state_class
    if icon:
        config["icon"] = icon
    return f"{settings.discovery_prefix}/sensor/{object_id}/config", config


def _column_meta(column: str) -> tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
    """Device class, unit, state class and icon for a solution/prediction column."""
    col = column.lower()
    if col.endswith("_soc_factor"):
        return "battery", "%", "measurement", "mdi:battery"
    if col.endswith("_energy_wh"):
        return "energy", "Wh", None, "mdi:lightning-bolt"
    if col.endswith("_amt_kwh"):
        return "monetary", "EUR/kWh", None, "mdi:currency-eur"
    if col.endswith("_amt"):
        return "monetary", "EUR", None, "mdi:currency-eur"
    if "price" in col:
        return "monetary", "EUR/kWh", None, "mdi:currency-eur"
    if "temp" in col:
        return "temperature", "°C", "measurement", "mdi:thermometer"
    if col.endswith("_factor"):
        return None, None, None, "mdi:plus-minus-variant"
    return None, None, None, None


class MQTTAdapter(AdapterProvider):
    """MQTT adapter provider publishing EOS data to Home Assistant via MQTT."""

    _broker: Optional[_Broker] = PrivateAttr(default=None)

    @classmethod
    def provider_id(cls) -> str:
        """Return the unique identifier for the adapter provider."""
        return "MQTT"

    def _settings(self) -> MQTTAdapterCommonSettings:
        return self.config.adapter.mqtt

    def _broker_client(self) -> Optional[_Broker]:
        if self._broker is None:
            self._broker = _Broker(self._settings())
        return self._broker

    def _publish_sensor(
        self,
        broker: _Broker,
        settings: MQTTAdapterCommonSettings,
        key: str,
        friendly_name: str,
        value: Any,
        attributes: Optional[dict[str, Any]] = None,
        device_class: Optional[str] = None,
        unit: Optional[str] = None,
        state_class: Optional[str] = None,
        icon: Optional[str] = None,
    ) -> None:
        config_topic, config = discovery_config(
            settings, key, friendly_name, device_class, unit, state_class, icon
        )
        if not broker.publish(config_topic, config):
            return
        broker.publish(
            f"{settings.topic_prefix}/sensor/{key}/state", state_payload(value, attributes)
        )

    # --- sensor groups -------------------------------------------------------

    def _publish_status(self, broker: _Broker, settings: MQTTAdapterCommonSettings) -> None:
        stage = self.ems.stage()
        self._publish_sensor(
            broker, settings, "status", "Status", str(stage), icon="mdi:cpu-48-bit"
        )
        solution = self.ems.optimization_solution()
        if solution is None:
            return
        self._publish_sensor(
            broker,
            settings,
            "solution_generated_at",
            "Solution generated at",
            solution.generated_at.to_iso8601_string(),
            icon="mdi:clock-outline",
        )
        if solution.valid_from is not None:
            self._publish_sensor(
                broker,
                settings,
                "solution_valid_from",
                "Solution valid from",
                solution.valid_from.to_iso8601_string(),
                icon="mdi:clock-outline",
            )
        if solution.valid_until is not None:
            self._publish_sensor(
                broker,
                settings,
                "solution_valid_until",
                "Solution valid until",
                solution.valid_until.to_iso8601_string(),
                icon="mdi:clock-outline",
            )
        self._publish_sensor(
            broker,
            settings,
            "solution_id",
            "Solution id",
            str(solution.id),
            icon="mdi:identifier",
        )
        self._publish_sensor(
            broker,
            settings,
            "solution_total_costs_amt",
            "Solution total costs",
            solution.total_costs_amt,
            device_class="monetary",
            unit="EUR",
        )
        self._publish_sensor(
            broker,
            settings,
            "solution_total_revenues_amt",
            "Solution total revenues",
            solution.total_revenues_amt,
            device_class="monetary",
            unit="EUR",
        )
        self._publish_sensor(
            broker,
            settings,
            "solution_total_losses_energy_wh",
            "Solution total losses",
            solution.total_losses_energy_wh,
            device_class="energy",
            unit="Wh",
        )
        if solution.fitness_score:
            self._publish_sensor(
                broker,
                settings,
                "solution_fitness_score",
                "Solution fitness score",
                min(solution.fitness_score),
                icon="mdi:target",
            )

    def _publish_solution(self, broker: _Broker, settings: MQTTAdapterCommonSettings) -> None:
        solution = self.ems.optimization_solution()
        if solution is None or not settings.publish_solution:
            return
        df = solution.solution.to_dataframe()
        if df.empty:
            return
        now = pd.Timestamp.now(tz=df.index.tz)
        rows = df.loc[:now]
        row = (rows.iloc[-1] if not rows.empty else df.iloc[0]).to_dict()
        attributes = {"slot_start": str(rows.index[-1]) if not rows.empty else str(df.index[0])}
        for column, value in row.items():
            key = f"sol_{sanitize_key(column)}"
            device_class, unit, state_class, icon = _column_meta(column)
            if column.lower().endswith("_soc_factor"):
                value = float(value) * 100.0
            self._publish_sensor(
                broker,
                settings,
                key,
                f"Solution {column}",
                value,
                attributes,
                device_class,
                unit,
                state_class,
                icon,
            )

    def _publish_instructions(self, broker: _Broker, settings: MQTTAdapterCommonSettings) -> None:
        if not settings.publish_instructions:
            return
        plan = self.ems.plan()
        if plan is None:
            return
        for instruction in plan.get_active_instructions():
            key = f"instruction_{sanitize_key(instruction.resource_id)}"
            attributes: dict[str, Any] = {}
            if isinstance(instruction, (FRBCInstruction, DDBCInstruction)):
                state = str(instruction.operation_mode_id).lower()
                attributes["operation_mode_factor"] = instruction.operation_mode_factor
                if (
                    isinstance(instruction, FRBCInstruction)
                    and instruction.peak_shaving_threshold_w is not None
                ):
                    attributes["peak_shaving_threshold_w"] = instruction.peak_shaving_threshold_w
            else:
                state = str(getattr(instruction, "operation_mode_id", "unknown"))
            self._publish_sensor(
                broker,
                settings,
                key,
                f"Instruction {instruction.resource_id}",
                state,
                attributes,
                icon="mdi:script-text-outline",
            )

    def _publish_plan_series(self, broker: _Broker, settings: MQTTAdapterCommonSettings) -> None:
        if not settings.publish_plan_series:
            return
        solution = self.ems.optimization_solution()
        if solution is None:
            return
        df = solution.solution.to_dataframe()
        if df.empty or len(df.index) < 2:
            return
        interval_s = max(60, int((df.index[1] - df.index[0]).total_seconds()))
        scale_w = 3600.0 / interval_s
        slots = [stamp.strftime("%m-%d %H:%M") for stamp in df.index]

        def series(column: str, scale: float = 1.0) -> Optional[dict[str, float]]:
            if column not in df.columns:
                return None
            return {s: round(float(v) * scale, 2) for s, v in zip(slots, df[column].tolist())}

        soc_plan: dict[str, dict[str, float]] = {}
        for column in df.columns:
            if column.lower().endswith("_soc_factor"):
                device = column[: -len("_soc_factor")]
                soc_plan[device] = series(column, 100.0)  # type: ignore[assignment]
        if soc_plan:
            self._publish_sensor(
                broker,
                settings,
                "soc_plan",
                "SOC plan",
                json.dumps(soc_plan, ensure_ascii=False),
                icon="mdi:battery-charging",
            )
        grid = series("grid_consumption_energy_wh", scale_w)
        feedin = series("grid_feedin_energy_wh", scale_w)
        if grid is not None or feedin is not None:
            grid_w: dict[str, float] = {}
            for s, v in (grid or {}).items():
                grid_w[s] = v
            for s, v in (feedin or {}).items():
                grid_w[s] = round(grid_w.get(s, 0.0) - v, 2)
            self._publish_sensor(
                broker,
                settings,
                "grid_plan",
                "Grid plan",
                json.dumps(grid_w),
                attributes={"unit": "W", "note": "positive = import, negative = feed-in"},
                icon="mdi:transmission-tower",
            )
        for column, key, name, icon in (
            ("load_energy_wh", "load_plan", "Load plan", "mdi:home-lightning-outline"),
            ("costs_amt", "cost_plan", "Cost plan", "mdi:cash"),
        ):
            data = series(column)
            if data is not None:
                self._publish_sensor(
                    broker, settings, key, name, json.dumps(data), icon=icon
                )
        prediction_df = solution.prediction.to_dataframe()
        if not prediction_df.empty:
            pv = series("pvforecast_ac_energy_wh", scale_w)
            if pv is None and "pvforecast_ac_energy_wh" in prediction_df.columns:
                pv = {
                    s: round(float(v) * scale_w, 2)
                    for s, v in zip(slots, prediction_df["pvforecast_ac_energy_wh"].tolist())
                }
            if pv is not None:
                self._publish_sensor(
                    broker, settings, "pv_plan", "PV plan", json.dumps(pv), icon="mdi:solar-power"
                )
            price = None
            if "elec_price_amt_kwh" in prediction_df.columns:
                price = {
                    s: round(float(v), 5)
                    for s, v in zip(slots, prediction_df["elec_price_amt_kwh"].tolist())
                }
            if price is not None:
                self._publish_sensor(
                    broker,
                    settings,
                    "price_plan",
                    "Price plan",
                    json.dumps(price),
                    icon="mdi:currency-eur",
                )

    def _publish_predictions(self, broker: _Broker, settings: MQTTAdapterCommonSettings) -> None:
        if not settings.publish_predictions:
            return
        solution = self.ems.optimization_solution()
        if solution is None:
            return
        df = solution.prediction.to_dataframe()
        if df.empty:
            return
        now = pd.Timestamp.now(tz=df.index.tz)
        today = now.normalize()
        tomorrow = today + pd.Timedelta(days=1)
        day_index = df.index.normalize()

        def day_sum(column: str, day) -> Optional[float]:
            if column not in df.columns:
                return None
            values = df[column][(day_index == day)]
            if values.empty:
                return None
            return round(float(values.sum()), 1)

        if "pvforecast_ac_energy_wh" in df.columns:
            self._publish_sensor(
                broker,
                settings,
                "pv_forecast_today_energy_wh",
                "PV forecast today",
                day_sum("pvforecast_ac_energy_wh", today),
                device_class="energy",
                unit="Wh",
            )
            self._publish_sensor(
                broker,
                settings,
                "pv_forecast_tomorrow_energy_wh",
                "PV forecast tomorrow",
                day_sum("pvforecast_ac_energy_wh", tomorrow),
                device_class="energy",
                unit="Wh",
            )
        if "loadforecast_energy_wh" in df.columns:
            self._publish_sensor(
                broker,
                settings,
                "load_forecast_today_energy_wh",
                "Load forecast today",
                day_sum("loadforecast_energy_wh", today),
                device_class="energy",
                unit="Wh",
            )
        if "elec_price_amt_kwh" in df.columns:
            future = df["elec_price_amt_kwh"][df.index >= now]
            if not future.empty:
                self._publish_sensor(
                    broker,
                    settings,
                    "price_next_amt_kwh",
                    "Price next slot",
                    round(float(future.iloc[0]), 5),
                    device_class="monetary",
                    unit="EUR/kWh",
                )
                self._publish_sensor(
                    broker,
                    settings,
                    "price_min_amt_kwh",
                    "Price minimum (forecast)",
                    round(float(future.min()), 5),
                    device_class="monetary",
                    unit="EUR/kWh",
                )
                self._publish_sensor(
                    broker,
                    settings,
                    "price_max_amt_kwh",
                    "Price maximum (forecast)",
                    round(float(future.max()), 5),
                    device_class="monetary",
                    unit="EUR/kWh",
                )

    def _publish_measurements(self, broker: _Broker, settings: MQTTAdapterCommonSettings) -> None:
        if not settings.publish_measurements:
            return
        measurement = self.measurement
        record_keys = list(measurement.record_keys)
        if not record_keys:
            return
        latest: dict[str, tuple[Any, Any]] = {}
        for record in reversed(measurement.records):
            for key in record_keys:
                if key in latest:
                    continue
                value = getattr(record, key, None)
                if value is not None:
                    latest[key] = (record.date_time, value)
            if len(latest) == len(record_keys):
                break
        for key, (date_time, value) in latest.items():
            sensor_key = f"meas_{sanitize_key(key)}"
            attributes = {"measured_at": str(date_time)} if date_time is not None else None
            # Device measurement values are stored as factors (0..1); HA shows percent.
            if key.lower().endswith("soc_factor") or key.lower().endswith("soc-factor"):
                try:
                    value = float(value) * 100.0
                except (TypeError, ValueError):
                    pass
                self._publish_sensor(
                    broker,
                    settings,
                    sensor_key,
                    f"Measurement {key}",
                    value,
                    attributes,
                    device_class="battery",
                    unit="%",
                    state_class="measurement",
                    icon="mdi:battery",
                )
                continue
            self._publish_sensor(
                broker,
                settings,
                sensor_key,
                f"Measurement {key}",
                value,
                attributes,
                icon="mdi:gauge",
            )

    # --- entry point ---------------------------------------------------------

    async def _update_data(self) -> None:
        """Publish EOS data for the current energy management stage."""
        settings = self._settings()
        broker = self._broker_client()
        if broker is None or broker.client() is None:
            return
        stage = self.ems.stage()
        try:
            self._publish_status(broker, settings)
            if stage == EnergyManagementStage.DATA_ACQUISITION:
                self._publish_measurements(broker, settings)
            if stage == EnergyManagementStage.CONTROL_DISPATCH:
                self._publish_solution(broker, settings)
                self._publish_instructions(broker, settings)
                self._publish_plan_series(broker, settings)
                self._publish_predictions(broker, settings)
            self.update_datetime = to_datetime()
        except Exception as e:
            logger.error(f"MQTT adapter: publishing failed: {e}")
