"""Presentation of the operating profiles and external inbound verification."""

from __future__ import annotations

from typing import Any

import voluptuous as vol
from homeassistant.config_entries import ConfigFlowResult
from homeassistant.helpers.selector import BooleanSelector, SelectOptionDict

from ...connection.operating_profile import (
    OPERATING_PROFILE_CLOUD_AND_HA,
    OPERATING_PROFILE_CUSTOM,
    OPERATING_PROFILE_HA_ONLY,
    PROFILE_REASON_INBOUND_VERIFIED,
    CollectorOperatingProfile,
)
from ...const import CONF_CONNECTION_STRATEGY
from ..common.presentation import _connection_strategy_selector

CONF_CONFIRM_CONNECTION_STRATEGY_RISK = "confirm_connection_strategy_risk"
# A one-shot action, not a third persisted strategy.
VERIFY_EXTERNAL_INBOUND = "verify_external_inbound"


def show_connection_form(
    flow: Any,
    profile: CollectorOperatingProfile,
    can_verify_external: bool,
    errors: dict[str, str],
) -> ConfigFlowResult:
    """Describe only the connection state verified by HA."""

    # A verified incoming route says nothing about what an external
    # gateway does with cloud traffic. Describe only what HA controls.
    external_inbound = profile.reason == PROFILE_REASON_INBOUND_VERIFIED
    inbound_label = (
        flow._tr(
            "common.dynamic.scan_route_inbound",
            "Collector connects on its own (no UDP request)",
        )
        if external_inbound
        else flow._operating_profile_label(OPERATING_PROFILE_HA_ONLY)
    )
    return flow.async_show_form(
        step_id="connection",
        data_schema=vol.Schema(
            {
                vol.Required(
                    CONF_CONNECTION_STRATEGY,
                    default=profile.connection_strategy,
                ): _connection_strategy_selector(
                    inbound_label,
                    flow._tr(
                        "common.dynamic.operating_profile_cloud_and_ha",
                        "Cloud + Home Assistant",
                    ),
                    extra_action=SelectOptionDict(
                        value=VERIFY_EXTERNAL_INBOUND,
                        label=flow._tr(
                            "common.dynamic.verify_external_inbound_action",
                            "Check incoming connection without changing the server address",
                        ),
                    ) if can_verify_external else None,
                )
            }
        ),
        errors=errors,
        description_placeholders={
            "current_profile": (
                inbound_label if external_inbound
                else flow._operating_profile_label(profile.profile)
            ),
            "profile_summary": flow._tr(
                "common.dynamic.operating_profile_summary_external_inbound",
                "Home Assistant waits for incoming connections. It sends no UDP requests and does not manage the address saved in the collector. Cloud availability depends on your network setup.",
            ) if external_inbound else flow._tr(
                {
                    OPERATING_PROFILE_CLOUD_AND_HA: (
                        "common.dynamic.operating_profile_summary_cloud_and_ha"
                    ),
                    OPERATING_PROFILE_HA_ONLY: (
                        "common.dynamic.operating_profile_summary_home_assistant_only"
                    ),
                    OPERATING_PROFILE_CUSTOM: (
                        "common.dynamic.operating_profile_summary_custom"
                    ),
                }[profile.profile],
                {
                    OPERATING_PROFILE_CLOUD_AND_HA: (
                        "The collector normally remains connected to its cloud service. "
                        "Home Assistant asks it to connect when data is needed. "
                        "Temporary traffic capture and control discovery are "
                        "available from this profile."
                    ),
                    OPERATING_PROFILE_HA_ONLY: (
                        "The collector connects directly to Home Assistant. "
                        "Its cloud service does not receive its data."
                    ),
                    OPERATING_PROFILE_CUSTOM: (
                        "The saved connection settings do not match either "
                        "normal profile. Choose the intended profile to run "
                        "a verified transition."
                    ),
                }[profile.profile],
            ),
        },
    )


def show_external_inbound_confirmation(flow: Any, *, submitted: bool) -> ConfigFlowResult:
    """Ask only for consent to restart; never prefill or request an address."""

    return flow.async_show_form(
        step_id="strategy_transition",
        data_schema=vol.Schema({
            vol.Required(CONF_CONFIRM_CONNECTION_STRATEGY_RISK, default=False): BooleanSelector(),
        }),
        errors=(
            {CONF_CONFIRM_CONNECTION_STRATEGY_RISK: "connection_strategy_risk_unconfirmed"}
            if submitted else {}
        ),
        description_placeholders={
            "target_strategy": flow._tr(
                "common.dynamic.scan_route_inbound",
                "Collector connects on its own (no UDP request)",
            ),
            "connection_strategy_risk": flow._tr(
                "common.dynamic.verify_external_inbound_risk",
                "The collector must already be connected. Home Assistant will restart it once "
                "without changing its server address or sending a UDP request. Only if the "
                "same collector returns will Home Assistant switch to waiting for incoming connections.",
            ),
            "connection_strategy_rollback": "",
        },
    )
