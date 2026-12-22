"""Optional independent collector restart during a managed inbound retry."""

from __future__ import annotations

import asyncio
from typing import Any

from homeassistant.config_entries import ConfigFlowResult
from homeassistant.helpers.selector import BooleanSelector
import voluptuous as vol

from ...connection.recovery.operator_restart import OperatorRestart
from ...const import (
    CONF_ENDPOINT_CONTROL_POLICY,
    CONF_ENDPOINT_WRITTEN_AT,
    CONF_ENDPOINT_WRITTEN_VALUE,
    CONF_STRATEGY_TRANSITION_STATE,
    CONNECTION_STRATEGY_CALLBACK_ON_DEMAND,
    ENDPOINT_CONTROL_INTEGRATION_MANAGED,
)
from ...timeout_policy import DEFAULT_ONBOARDING_TIMEOUT_POLICY


def can_offer_operator_restart(flow: Any) -> bool:
    """Offer this only for an existing, HA-managed address, never a first write."""

    data = flow._config_entry.data
    return (
        flow._transition_current_strategy() == CONNECTION_STRATEGY_CALLBACK_ON_DEMAND
        and data.get(CONF_ENDPOINT_CONTROL_POLICY) == ENDPOINT_CONTROL_INTEGRATION_MANAGED
        and bool(data.get(CONF_ENDPOINT_WRITTEN_VALUE))
        and bool(data.get(CONF_ENDPOINT_WRITTEN_AT))
        and CONF_STRATEGY_TRANSITION_STATE not in data
    )


async def async_arm_operator_restart(flow: Any) -> ConfigFlowResult:
    """Only prompt after the verifier owns the socket and inhibits triggers."""

    flow._operator_restart = gate = OperatorRestart()
    flow._transition_task = task = flow.hass.async_create_task(
        flow._async_run_strategy_transition_task()
    )
    try:
        await asyncio.wait((gate.ready, task), return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError:
        task.cancel()
        raise
    return await flow.async_step_strategy_transition_operator()


async def async_confirm_operator_restart(
    flow: Any, user_input: dict[str, Any] | None = None,
) -> ConfigFlowResult:
    """No reconnect can substitute for the user's independent restart."""

    gate, task = flow._operator_restart, flow._transition_task
    if gate is None or task is None:
        return await flow.async_step_strategy_transition_cancel()
    if task.done():
        return await flow.async_step_strategy_transition_result()
    if user_input is None:
        return flow.async_show_form(
            step_id="strategy_transition_operator",
            data_schema=vol.Schema({
                vol.Required("collector_restarted", default=False): BooleanSelector(),
            }),
            description_placeholders={
                "seconds": str(int(DEFAULT_ONBOARDING_TIMEOUT_POLICY.inbound_operator_confirm_timeout)),
            },
        )
    confirmed = user_input.get("collector_restarted") is True
    gate.answer(confirmed)
    if not confirmed:
        await task
        return await flow.async_step_strategy_transition_cancel()
    return await flow.async_step_strategy_transition_progress()
