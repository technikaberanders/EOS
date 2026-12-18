<!--
  DOCS.md is used by Home Assistant for the Add-on Store documentation.
-->

# Akkudoktor-EOS – Home Assistant Add-on Documentation

## Overview

**Akkudoktor-EOS** is a Home Assistant add-on that optimizes household energy flows such as battery storage, photovoltaic (PV) generation, grid usage, and controllable loads.

The add-on is designed to be *practical and user-focused*: once configured, it runs automatically in the background and integrates seamlessly with Home Assistant. Advanced optimization logic and simulations are handled internally — no programming required.

EOS is especially suited for users who:

* Have a home battery and/or PV system
* Want to use forecasts to make smarter energy decisions
* Prefer a transparent, configurable, and locally running solution


## Features

* 🔋 Battery and storage optimization
* ☀️ PV forecast integration
* ⚡ Load and power profile optimization
* 🧠 Forecast-based optimization
* 🧩 Modular simulation and controller architecture
* 🏠 Native Home Assistant add-on integration
* 📡 Full MQTT sensor export with Home Assistant discovery (this fork)
* 📊 Designed for extensibility with custom energy devices

## MQTT sensor export (fork feature)

This fork adds an **MQTT adapter** that publishes all EOS data to the MQTT broker
and registers it in Home Assistant via MQTT discovery — one device "Akkudoktor EOS"
with a sensor for every value EOS knows.

### Enable it

Add the `MQTT` provider next to the existing ones in the EOS configuration
(EOSdash → Config → `adapter/provider`), e.g.:

```json
"adapter": { "provider": ["HomeAssistant", "MQTT"] }
```

Inside the add-on the broker connection (host, port, user, password) is taken
automatically from the Supervisor — no credentials to configure. The add-on
declares `services: mqtt:need`, so the Mosquitto add-on credentials are read
over the Supervisor Unix socket. For standalone (Docker) runs set
`adapter/mqtt/broker_host`, `broker_port`, `broker_username` and
`broker_password` instead.

### Published sensors

All sensors are retained and share the availability topic `eos/availability`
(LWT: the device goes `offline` when EOS stops).

| Group | Sensor ids (`sensor.eos_*`) | Content |
|---|---|---|
| Status | `status`, `solution_generated_at`, `solution_valid_from`, `solution_valid_until`, `solution_id`, `solution_total_costs_amt`, `solution_total_revenues_amt`, `solution_total_losses_energy_wh`, `solution_fitness_score` | EMS stage and totals of the latest optimization |
| Solution | `sol_<column>` for every solution column | Value of the current slot: `sol_load_energy_wh`, `sol_grid_consumption_energy_wh`, `sol_grid_feedin_energy_wh`, `sol_costs_amt`, `sol_revenue_amt`, `sol_losses_energy_wh`, per device `sol_<device>_soc_factor` (as %), `sol_<device>_energy_wh`, operation-mode columns |
| Instructions | `instruction_<resource_id>` | Active FRBC/DDBC instruction per device (state = operation mode, factor as attribute) |
| Plan series | `soc_plan`, `grid_plan`, `load_plan`, `pv_plan`, `price_plan`, `cost_plan` | The whole plan of the next slots as JSON (`"MM-DD HH:MM": value`); grid in W (import +, feed-in −) |
| Predictions | `pv_forecast_today_energy_wh`, `pv_forecast_tomorrow_energy_wh`, `load_forecast_today_energy_wh`, `price_next_amt_kwh`, `price_min_amt_kwh`, `price_max_amt_kwh` | Day sums and price extremes of the current forecasts |
| Measurements | `meas_<key>` | Latest value per EOS measurement key (device SoC as %, meter readings as reported), with `measured_at` attribute |

Topics: discovery under `homeassistant/sensor/eos_<id>/config`, states as JSON
under `eos/sensor/<id>/state` (`{"value": …, …attributes}`). Prefixes are
configurable via `adapter/mqtt/topic_prefix` and `adapter/mqtt/discovery_prefix`;
the groups can be switched off individually (`publish_solution`,
`publish_instructions`, `publish_measurements`, `publish_predictions`,
`publish_plan_series`).

Publishing happens with every energy management cycle: measurements after data
acquisition, solution/instructions/plans/predictions after each optimization.
